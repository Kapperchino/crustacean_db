use std::ffi::{CString, c_int};

use bytes::Bytes;
use crustacean_client::{
    attempt::ConflictKind, page::PageRequest, scan::Limits, transaction::Transaction, write::Write,
};
use crustacean_core::{
    atomic::AtomicOp,
    error::ErrorCode,
    key::KeyRange,
    mutation::{OffsetWidth, StampTemplate},
    system::METADATA_VERSION,
    version::Version,
};

use crate::{
    convert::{bytes, direction, isolation, selector, status},
    errors::{EXACT_MODE_WITHOUT_LIMITS, INVALID_MUTATION_TYPE},
    future::{FdbFuture, Value, launch, ready},
    network::api_version,
    options,
};

const SMALL_PAGE: usize = 256;
const MEDIUM_PAGE: usize = 1_000;
const LARGE_PAGE: usize = 4_096;
const SERIAL_PAGE: usize = 80_000;
const METADATA_OPERAND: &[u8] = &[0; 14];
const ITERATOR_PAGES: [usize; 10] = [
    4_096, 6_144, 9_216, 13_824, 20_736, 31_104, 46_656, 69_984, 80_000, 120_000,
];

fn limits(
    rows: c_int,
    target_bytes: c_int,
    mode: c_int,
    iteration: c_int,
) -> Result<Limits, ErrorCode> {
    let bounded = |limit: c_int| match limit {
        0 | -1 => Ok(usize::MAX),
        limit => usize::try_from(limit).map_err(|_| ErrorCode::RANGE_LIMITS_INVALID),
    };
    let (rows, bytes) = (bounded(rows)?, bounded(target_bytes)?);
    let page = match mode {
        -2 | 4 => Ok(SERIAL_PAGE),
        -1 if iteration > 0 => {
            Ok(ITERATOR_PAGES[(iteration as usize).min(ITERATOR_PAGES.len()) - 1])
        }
        0 if rows == usize::MAX && bytes == usize::MAX => Err(EXACT_MODE_WITHOUT_LIMITS),
        0 => Ok(usize::MAX),
        1 => Ok(SMALL_PAGE),
        2 => Ok(MEDIUM_PAGE),
        3 => Ok(LARGE_PAGE),
        _ => Err(ErrorCode::CLIENT_INVALID_OPERATION),
    }?;
    Ok(Limits {
        rows,
        bytes: bytes.min(page),
    })
}

fn atomic(code: c_int, key: Bytes, operand: Bytes) -> Result<Write, ErrorCode> {
    let modern = api_version() >= 510;
    let op = match (code, modern) {
        (2, _) => Some(AtomicOp::Add),
        (6, true) | (19, _) => Some(AtomicOp::And),
        (6, false) => Some(AtomicOp::LegacyAnd),
        (7, _) => Some(AtomicOp::Or),
        (8, _) => Some(AtomicOp::Xor),
        (9, _) => Some(AtomicOp::AppendIfFits),
        (12, _) => Some(AtomicOp::Max),
        (13, true) | (18, _) => Some(AtomicOp::Min),
        (13, false) => Some(AtomicOp::LegacyMin),
        (16, _) => Some(AtomicOp::ByteMin),
        (17, _) => Some(AtomicOp::ByteMax),
        (20, _) => Some(AtomicOp::CompareAndClear),
        _ => None,
    };
    let width = match api_version() {
        520.. => OffsetWidth::FourBytes,
        _ => OffsetWidth::TwoBytes,
    };
    match (op, code, width) {
        (Some(op), _, _) => Ok(Write::Atomic { op, key, operand }),
        (None, 14, width) => StampTemplate::parse(&key, width).map(|key| Write::StampedKey {
            key,
            value: operand,
        }),
        (None, 15, _) if key == METADATA_VERSION && operand != METADATA_OPERAND => {
            Err(ErrorCode::CLIENT_INVALID_OPERATION)
        }
        (None, 15, OffsetWidth::FourBytes) => {
            StampTemplate::parse(&operand, width).map(|value| Write::StampedValue { key, value })
        }
        (None, 15, OffsetWidth::TwoBytes) => {
            let leading = Bytes::from([operand.as_ref(), &[0; 4]].concat());
            StampTemplate::parse(&leading, OffsetWidth::FourBytes)
                .map(|value| Write::StampedValue { key, value })
        }
        _ => Err(INVALID_MUTATION_TYPE),
    }
}

unsafe fn range(
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
) -> Result<KeyRange, ErrorCode> {
    unsafe { KeyRange::new(bytes(begin, begin_len), bytes(end, end_len)) }
}

unsafe fn write(transaction: *mut Transaction, write: Result<Write, ErrorCode>) {
    unsafe { &*transaction }.attempt().write(write);
}

pub unsafe extern "C" fn fdb_transaction_destroy(transaction: *mut Transaction) {
    match transaction.is_null() {
        true => (),
        false => drop(unsafe { Box::from_raw(transaction) }),
    }
}

pub unsafe extern "C" fn fdb_transaction_cancel(transaction: *mut Transaction) {
    unsafe { &*transaction }.cancel();
}

pub unsafe extern "C" fn fdb_transaction_reset(transaction: *mut Transaction) {
    unsafe { &*transaction }.reset();
}

pub unsafe extern "C" fn fdb_transaction_set_option(
    transaction: *mut Transaction,
    option: c_int,
    value: *const u8,
    len: c_int,
) -> c_int {
    let attempt = unsafe { &*transaction }.attempt();
    status(options::transaction(&attempt, option, &unsafe {
        bytes(value, len)
    }))
}

pub unsafe extern "C" fn fdb_transaction_set_read_version(
    transaction: *mut Transaction,
    version: i64,
) {
    unsafe { &*transaction }
        .attempt()
        .set_read_version(Version(version));
}

pub unsafe extern "C" fn fdb_transaction_get_read_version(
    transaction: *mut Transaction,
) -> *mut FdbFuture {
    let version = unsafe { &*transaction }.attempt().read_version();
    launch(async move { version.await.map(|version| Value::Int64(version.0)) })
}

pub unsafe extern "C" fn fdb_transaction_get(
    transaction: *mut Transaction,
    key: *const u8,
    len: c_int,
    snapshot: c_int,
) -> *mut FdbFuture {
    let value = unsafe { &*transaction }
        .attempt()
        .get(unsafe { bytes(key, len) }, isolation(snapshot));
    launch(async move { value.await.map(Value::Optional) })
}

pub unsafe extern "C" fn fdb_transaction_get_key(
    transaction: *mut Transaction,
    key: *const u8,
    len: c_int,
    or_equal: c_int,
    offset: c_int,
    snapshot: c_int,
) -> *mut FdbFuture {
    let selector = unsafe { selector(key, len, or_equal, offset) };
    let key = unsafe { &*transaction }
        .attempt()
        .get_key(selector, isolation(snapshot));
    launch(async move { key.await.map(Value::Key) })
}

pub unsafe extern "C" fn fdb_transaction_get_range(
    transaction: *mut Transaction,
    begin: *const u8,
    begin_len: c_int,
    begin_or_equal: c_int,
    begin_offset: c_int,
    end: *const u8,
    end_len: c_int,
    end_or_equal: c_int,
    end_offset: c_int,
    limit: c_int,
    target_bytes: c_int,
    mode: c_int,
    iteration: c_int,
    snapshot: c_int,
    reverse: c_int,
) -> *mut FdbFuture {
    let begin = unsafe { selector(begin, begin_len, begin_or_equal, begin_offset) };
    let end = unsafe { selector(end, end_len, end_or_equal, end_offset) };
    match limits(limit, target_bytes, mode, iteration) {
        Err(error) => ready(Err(error)),
        Ok(limits) => {
            let page = unsafe { &*transaction }.attempt().get_range(PageRequest {
                begin,
                end,
                direction: direction(reverse),
                limits,
                isolation: isolation(snapshot),
            });
            launch(async move { page.await.map(Value::from) })
        }
    }
}

pub unsafe extern "C" fn fdb_transaction_get_mapped_range(
    transaction: *mut Transaction,
    begin: *const u8,
    begin_len: c_int,
    begin_or_equal: c_int,
    begin_offset: c_int,
    end: *const u8,
    end_len: c_int,
    end_or_equal: c_int,
    end_offset: c_int,
    mapper: *const u8,
    mapper_len: c_int,
    limit: c_int,
    target_bytes: c_int,
    mode: c_int,
    iteration: c_int,
    snapshot: c_int,
    reverse: c_int,
) -> *mut FdbFuture {
    let begin = unsafe { selector(begin, begin_len, begin_or_equal, begin_offset) };
    let end = unsafe { selector(end, end_len, end_or_equal, end_offset) };
    let mapper = unsafe { bytes(mapper, mapper_len) };
    match limits(limit, target_bytes, mode, iteration) {
        Err(error) => ready(Err(error)),
        Ok(limits) => {
            let request = PageRequest {
                begin,
                end,
                direction: direction(reverse),
                limits,
                isolation: isolation(snapshot),
            };
            let page = unsafe { &*transaction }
                .attempt()
                .get_mapped_range(request, mapper);
            launch(async move { page.await.map(Value::from) })
        }
    }
}

pub unsafe extern "C" fn fdb_transaction_get_addresses_for_key(
    transaction: *mut Transaction,
    key: *const u8,
    len: c_int,
) -> *mut FdbFuture {
    let key = unsafe { bytes(key, len) };
    let addresses = unsafe { &*transaction }.attempt().addresses(key);
    launch(async move {
        addresses
            .await?
            .into_iter()
            .map(CString::new)
            .collect::<Result<Vec<_>, _>>()
            .map(Value::from)
            .map_err(|_| ErrorCode::INTERNAL_ERROR)
    })
}

pub unsafe extern "C" fn fdb_transaction_set(
    transaction: *mut Transaction,
    key: *const u8,
    key_len: c_int,
    value: *const u8,
    value_len: c_int,
) {
    unsafe {
        let request = Write::Set {
            key: bytes(key, key_len),
            value: bytes(value, value_len),
        };
        write(transaction, Ok(request));
    }
}

pub unsafe extern "C" fn fdb_transaction_atomic_op(
    transaction: *mut Transaction,
    key: *const u8,
    key_len: c_int,
    operand: *const u8,
    operand_len: c_int,
    operation: c_int,
) {
    unsafe {
        let request = atomic(operation, bytes(key, key_len), bytes(operand, operand_len));
        write(transaction, request);
    }
}

pub unsafe extern "C" fn fdb_transaction_clear(
    transaction: *mut Transaction,
    key: *const u8,
    len: c_int,
) {
    unsafe {
        write(transaction, Ok(Write::Clear(bytes(key, len))));
    }
}

pub unsafe extern "C" fn fdb_transaction_clear_range(
    transaction: *mut Transaction,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
) {
    unsafe {
        let request = range(begin, begin_len, end, end_len).map(Write::ClearRange);
        write(transaction, request);
    }
}

pub unsafe extern "C" fn fdb_transaction_watch(
    transaction: *mut Transaction,
    key: *const u8,
    len: c_int,
) -> *mut FdbFuture {
    let watch = unsafe { &*transaction }
        .attempt()
        .watch(unsafe { bytes(key, len) });
    launch(async move { watch.await.map(|_| Value::Nothing) })
}

async fn versionstamps_settled() {
    tokio::task::yield_now().await;
}

pub unsafe extern "C" fn fdb_transaction_commit(transaction: *mut Transaction) -> *mut FdbFuture {
    let commit = unsafe { &*transaction }.commit();
    launch(async move {
        let outcome = commit.await;
        versionstamps_settled().await;
        outcome.map(|_| Value::Nothing)
    })
}

pub unsafe extern "C" fn fdb_transaction_get_committed_version(
    transaction: *mut Transaction,
    out: *mut i64,
) -> c_int {
    unsafe { *out = (*transaction).committed_version().0 };
    0
}

pub unsafe extern "C" fn fdb_transaction_get_approximate_size(
    transaction: *mut Transaction,
) -> *mut FdbFuture {
    let size = unsafe { &*transaction }.attempt().approximate_size();
    ready(size.map(|size| Value::Int64(size as i64)))
}

pub unsafe extern "C" fn fdb_transaction_get_total_cost(
    transaction: *mut Transaction,
) -> *mut FdbFuture {
    let cost = unsafe { &*transaction }.attempt().total_cost();
    ready(cost.map(|cost| Value::Int64(cost as i64)))
}

pub unsafe extern "C" fn fdb_transaction_get_tag_throttled_duration(
    transaction: *mut Transaction,
) -> *mut FdbFuture {
    let seconds = unsafe { &*transaction }.attempt().tag_throttled_seconds();
    ready(seconds.map(Value::Double))
}

pub unsafe extern "C" fn fdb_transaction_get_versionstamp(
    transaction: *mut Transaction,
) -> *mut FdbFuture {
    let stamp = unsafe { &*transaction }.attempt().versionstamp();
    launch(async move {
        stamp
            .await
            .map(|stamp| Value::Key(Bytes::copy_from_slice(&stamp.to_bytes())))
    })
}

pub unsafe extern "C" fn fdb_transaction_on_error(
    transaction: *mut Transaction,
    error: c_int,
) -> *mut FdbFuture {
    let recovery = unsafe { &*transaction }.on_error(ErrorCode(error));
    launch(async move { recovery.await.map(|_| Value::Nothing) })
}

pub unsafe extern "C" fn fdb_transaction_add_conflict_range(
    transaction: *mut Transaction,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
    kind: c_int,
) -> c_int {
    let kind = match kind {
        0 => Ok(ConflictKind::Read),
        1 => Ok(ConflictKind::Write),
        _ => Err(ErrorCode::CLIENT_INVALID_OPERATION),
    };
    let range = unsafe { range(begin, begin_len, end, end_len) };
    status(kind.and_then(|kind| {
        unsafe { &*transaction }
            .attempt()
            .add_conflict(kind, &range?);
        Ok(())
    }))
}

pub unsafe extern "C" fn fdb_transaction_get_estimated_range_size_bytes(
    transaction: *mut Transaction,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
) -> *mut FdbFuture {
    let attempt = unsafe { &*transaction }.attempt();
    match unsafe { range(begin, begin_len, end, end_len) } {
        Err(error) => ready(Err(error)),
        Ok(range) => {
            let size = attempt.estimated_size(range);
            launch(async move { size.await.map(|size| Value::Int64(size as i64)) })
        }
    }
}

pub unsafe extern "C" fn fdb_transaction_get_range_split_points(
    transaction: *mut Transaction,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
    chunk: i64,
) -> *mut FdbFuture {
    let attempt = unsafe { &*transaction }.attempt();
    let chunk = usize::try_from(chunk).map_err(|_| ErrorCode::CLIENT_INVALID_OPERATION);
    let request = unsafe { range(begin, begin_len, end, end_len) }
        .and_then(|range| chunk.map(|chunk| attempt.split_points(range, chunk)));
    match request {
        Err(error) => ready(Err(error)),
        Ok(points) => launch(async move { points.await.map(Value::from) }),
    }
}
