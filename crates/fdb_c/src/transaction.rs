use std::{
    ffi::{CString, c_int},
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
};

use crustacean_backup::database::Transaction;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_native_client::entrance::RangeErrand;
use crustacean_native_database::{
    attempt::Attempt, deferral::Deferral, transaction::NativeTransaction,
};
use crustacean_read_your_writes::page::{Limits, Query};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::{
    convert::{bytes, direction, isolation, optional, selector, status},
    database::FdbDatabase,
    errors::EXACT_MODE_WITHOUT_LIMITS,
    future::{FdbFuture, Value, launch, ready as settled},
    options::{self, TRANSACTION_OPTIONS},
    seats::Remote,
};

const SMALL_PAGE: i32 = 256;
const MEDIUM_PAGE: i32 = 1_000;
const LARGE_PAGE: i32 = 4_096;
const SERIAL_PAGE: i32 = 80_000;
const ITERATOR_PAGES: [i32; 10] = [
    4_096, 6_144, 9_216, 13_824, 20_736, 31_104, 46_656, 69_984, 80_000, 120_000,
];

pub struct Table {
    transaction: Result<NativeTransaction, Fault>,
    deferral: Deferral,
}

impl From<Result<NativeTransaction, Fault>> for Table {
    fn from(transaction: Result<NativeTransaction, Fault>) -> Self {
        let flaw = match &transaction {
            Ok(transaction) => transaction.flaw(),
            Err(fault) => Some(*fault),
        };
        Self {
            transaction,
            deferral: flaw.into(),
        }
    }
}

impl Table {
    fn note(&self, change: impl FnOnce(&NativeTransaction) -> Result<(), Fault>) {
        if let Ok(transaction) = &self.transaction {
            self.deferral.note(|| change(transaction));
        }
    }

    fn ask(
        &self,
        question: impl FnOnce(&NativeTransaction) -> Operation<Value>,
    ) -> Operation<Value> {
        match &self.transaction {
            Ok(transaction) => self.deferral.ask(|| question(transaction)),
            Err(fault) => ready(Err(*fault)).boxed_local(),
        }
    }

    fn examine(&self, question: impl FnOnce(&Attempt) -> Value) -> Operation<Value> {
        self.ask(|transaction| ready(Ok(question(&transaction.attempt()))).boxed_local())
    }

    fn renew(&self) {
        if let Ok(transaction) = &self.transaction {
            let outcome = transaction.reset();
            self.deferral.renew(outcome.err().or(transaction.flaw()));
        }
    }

    fn cancel(&self) {
        self.transaction.iter().for_each(NativeTransaction::cancel);
    }

    fn recover(&self, fault: Fault) -> Operation<Value> {
        match &self.transaction {
            Err(fault) => ready(Err(*fault)).boxed_local(),
            Ok(transaction) => {
                let (deferral, recovering) = (self.deferral.clone(), transaction.recover(fault));
                async move {
                    recovering.await?;
                    deferral.renew(None);
                    Ok(Value::Nothing)
                }
                .boxed_local()
            }
        }
    }
}

pub struct FdbTransaction {
    table: Remote<Table>,
    committed: Arc<AtomicI64>,
}

impl FdbTransaction {
    pub fn of(FdbDatabase(hall): FdbDatabase) -> Self {
        Self::with(move || hall.here().map(|hall| hall.table()))
    }

    pub fn with(make: impl FnOnce() -> Option<Table> + Send + 'static) -> Self {
        let table = Remote::seat(move || {
            let missing = Fault::genuine(ErrorCode::OPERATION_CANCELLED);
            make().unwrap_or_else(|| Table::from(Err(missing)))
        });
        Self {
            table,
            committed: Arc::new(AtomicI64::new(Version::NONE.0)),
        }
    }

    fn note(&self, change: impl FnOnce(&NativeTransaction) -> Result<(), Fault> + Send + 'static) {
        self.table.visit(move |table| table.note(change));
    }

    pub fn ask(
        &self,
        question: impl FnOnce(&NativeTransaction) -> Operation<Value> + Send + 'static,
    ) -> *mut FdbFuture {
        launch(&self.table, move |table| table.ask(question))
    }

    fn examine(&self, question: impl FnOnce(&Attempt) -> Value + Send + 'static) -> *mut FdbFuture {
        launch(&self.table, move |table| table.examine(question))
    }
}

fn limits(
    rows: c_int,
    target_bytes: c_int,
    mode: c_int,
    iteration: c_int,
) -> Result<Limits, ErrorCode> {
    let bounded = |limit: c_int| match limit {
        0 | -1 => Ok(None),
        1.. => Ok(Some(limit)),
        _ => Err(ErrorCode::RANGE_LIMITS_INVALID),
    };
    let (rows, bytes) = (bounded(rows)?, bounded(target_bytes)?);
    let page = match mode {
        -2 | 4 => Ok(Some(SERIAL_PAGE)),
        -1 if iteration > 0 => {
            let step = (iteration as usize).min(ITERATOR_PAGES.len()) - 1;
            Ok(Some(ITERATOR_PAGES[step]))
        }
        0 if rows.is_none() && bytes.is_none() => Err(EXACT_MODE_WITHOUT_LIMITS),
        0 => Ok(None),
        1 => Ok(Some(SMALL_PAGE)),
        2 => Ok(Some(MEDIUM_PAGE)),
        3 => Ok(Some(LARGE_PAGE)),
        _ => Err(ErrorCode::CLIENT_INVALID_OPERATION),
    }?;
    Ok(Limits {
        rows,
        least_rows: 1,
        bytes: match (bytes, page) {
            (Some(bytes), Some(page)) => Some(bytes.min(page)),
            (bytes, page) => bytes.or(page),
        },
    })
}

pub unsafe fn range(
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
) -> Result<KeyRange, ErrorCode> {
    unsafe { KeyRange::new(bytes(begin, begin_len), bytes(end, end_len)) }
}

pub unsafe extern "C" fn fdb_transaction_destroy(transaction: *mut FdbTransaction) {
    if !transaction.is_null() {
        drop(unsafe { Box::from_raw(transaction) });
    }
}

pub unsafe extern "C" fn fdb_transaction_cancel(transaction: *mut FdbTransaction) {
    unsafe { &*transaction }.table.visit(Table::cancel);
}

pub unsafe extern "C" fn fdb_transaction_reset(transaction: *mut FdbTransaction) {
    unsafe { &*transaction }.table.visit(Table::renew);
}

pub unsafe extern "C" fn fdb_transaction_set_option(
    transaction: *mut FdbTransaction,
    option: c_int,
    value: *const u8,
    len: c_int,
) -> c_int {
    let value = unsafe { optional(value, len) };
    status(options::known(TRANSACTION_OPTIONS, option).map(|()| {
        unsafe { &*transaction }
            .note(move |transaction| transaction.option(option, value.as_deref()));
    }))
}

pub unsafe extern "C" fn fdb_transaction_set_read_version(
    transaction: *mut FdbTransaction,
    version: i64,
) {
    unsafe { &*transaction }
        .note(move |transaction| transaction.attempt().set_version(Version(version)));
}

pub unsafe extern "C" fn fdb_transaction_get_read_version(
    transaction: *mut FdbTransaction,
) -> *mut FdbFuture {
    unsafe { &*transaction }.ask(|transaction| {
        let version = transaction.read_version();
        version
            .map_ok(|version| Value::Int64(version.0))
            .boxed_local()
    })
}

pub unsafe extern "C" fn fdb_transaction_get(
    transaction: *mut FdbTransaction,
    key: *const u8,
    len: c_int,
    snapshot: c_int,
) -> *mut FdbFuture {
    let (key, isolation) = (unsafe { bytes(key, len) }, isolation(snapshot));
    unsafe { &*transaction }.ask(move |transaction| {
        let value = transaction.attempt().get(key, isolation);
        value.map_ok(Value::Optional).boxed_local()
    })
}

pub unsafe extern "C" fn fdb_transaction_get_key(
    transaction: *mut FdbTransaction,
    key: *const u8,
    len: c_int,
    or_equal: c_int,
    offset: c_int,
    snapshot: c_int,
) -> *mut FdbFuture {
    let selector = unsafe { selector(key, len, or_equal, offset) };
    let isolation = isolation(snapshot);
    unsafe { &*transaction }.ask(move |transaction| {
        let found = transaction.attempt().find(selector, isolation);
        found.map_ok(Value::Key).boxed_local()
    })
}

pub unsafe extern "C" fn fdb_transaction_get_range(
    transaction: *mut FdbTransaction,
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
        Err(error) => settled(Err(error)),
        Ok(limits) => {
            let query = Query { begin, end, limits };
            let (direction, isolation) = (direction(reverse), isolation(snapshot));
            unsafe { &*transaction }.ask(move |transaction| {
                let page = transaction.attempt().scan(query, direction, isolation);
                page.map_ok(Value::from).boxed_local()
            })
        }
    }
}

pub unsafe extern "C" fn fdb_transaction_get_mapped_range(
    transaction: *mut FdbTransaction,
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
        Err(error) => settled(Err(error)),
        Ok(limits) => {
            let query = Query { begin, end, limits };
            let (direction, isolation) = (direction(reverse), isolation(snapshot));
            unsafe { &*transaction }.ask(move |transaction| {
                let attempt = transaction.attempt();
                let page = attempt.scan_mapped(query, mapper, direction, isolation);
                page.map_ok(Value::from).boxed_local()
            })
        }
    }
}

pub unsafe extern "C" fn fdb_transaction_get_addresses_for_key(
    transaction: *mut FdbTransaction,
    key: *const u8,
    len: c_int,
) -> *mut FdbFuture {
    let key = unsafe { bytes(key, len) };
    unsafe { &*transaction }.ask(move |transaction| {
        let addresses = transaction.attempt().addresses(key);
        async move {
            let texts = addresses.await?.into_iter().map(CString::new);
            texts
                .collect::<Result<Vec<_>, _>>()
                .map(Value::from)
                .map_err(|_| Fault::INTERNAL)
        }
        .boxed_local()
    })
}

pub unsafe extern "C" fn fdb_transaction_set(
    transaction: *mut FdbTransaction,
    key: *const u8,
    key_len: c_int,
    value: *const u8,
    value_len: c_int,
) {
    let (key, value) = unsafe { (bytes(key, key_len), bytes(value, value_len)) };
    unsafe { &*transaction }.note(move |transaction| transaction.attempt().set(key, value));
}

pub unsafe extern "C" fn fdb_transaction_atomic_op(
    transaction: *mut FdbTransaction,
    key: *const u8,
    key_len: c_int,
    operand: *const u8,
    operand_len: c_int,
    operation: c_int,
) {
    let (key, operand) = unsafe { (bytes(key, key_len), bytes(operand, operand_len)) };
    let operation = operation as u32;
    unsafe { &*transaction }
        .note(move |transaction| transaction.attempt().atomic(operation, key, operand));
}

pub unsafe extern "C" fn fdb_transaction_clear(
    transaction: *mut FdbTransaction,
    key: *const u8,
    len: c_int,
) {
    let key = unsafe { bytes(key, len) };
    unsafe { &*transaction }.note(move |transaction| transaction.attempt().erase(key));
}

pub unsafe extern "C" fn fdb_transaction_clear_range(
    transaction: *mut FdbTransaction,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
) {
    let range = unsafe { range(begin, begin_len, end, end_len) };
    unsafe { &*transaction }
        .note(move |transaction| transaction.attempt().clear(&range.map_err(Fault::genuine)?));
}

pub unsafe extern "C" fn fdb_transaction_watch(
    transaction: *mut FdbTransaction,
    key: *const u8,
    len: c_int,
) -> *mut FdbFuture {
    let key = unsafe { bytes(key, len) };
    unsafe { &*transaction }.ask(move |transaction| {
        let watch = transaction.attempt().watch(key);
        watch.map_ok(|()| Value::Nothing).boxed_local()
    })
}

pub unsafe extern "C" fn fdb_transaction_commit(
    transaction: *mut FdbTransaction,
) -> *mut FdbFuture {
    let transaction = unsafe { &*transaction };
    let committed = transaction.committed.clone();
    transaction.ask(move |transaction| {
        let (transaction, committing) = (transaction.clone(), transaction.commit());
        async move {
            committing.await?;
            let version = transaction.committed_version().0;
            committed.store(version, Ordering::Release);
            Ok(Value::Nothing)
        }
        .boxed_local()
    })
}

pub unsafe extern "C" fn fdb_transaction_get_committed_version(
    transaction: *mut FdbTransaction,
    out: *mut i64,
) -> c_int {
    unsafe { *out = (*transaction).committed.load(Ordering::Acquire) };
    0
}

pub unsafe extern "C" fn fdb_transaction_get_approximate_size(
    transaction: *mut FdbTransaction,
) -> *mut FdbFuture {
    unsafe { &*transaction }.examine(|attempt| Value::Int64(attempt.size()))
}

pub unsafe extern "C" fn fdb_transaction_get_total_cost(
    transaction: *mut FdbTransaction,
) -> *mut FdbFuture {
    unsafe { &*transaction }.examine(|attempt| Value::Int64(attempt.cost()))
}

pub unsafe extern "C" fn fdb_transaction_get_tag_throttled_duration(
    transaction: *mut FdbTransaction,
) -> *mut FdbFuture {
    unsafe { &*transaction }.examine(|attempt| Value::Double(attempt.held_back()))
}

pub unsafe extern "C" fn fdb_transaction_get_versionstamp(
    transaction: *mut FdbTransaction,
) -> *mut FdbFuture {
    unsafe { &*transaction }.ask(|transaction| {
        let stamp = transaction.versionstamp();
        stamp.map_ok(Value::Key).boxed_local()
    })
}

pub unsafe extern "C" fn fdb_transaction_on_error(
    transaction: *mut FdbTransaction,
    error: c_int,
) -> *mut FdbFuture {
    let fault = Fault::genuine(ErrorCode(error));
    launch(&unsafe { &*transaction }.table, move |table| {
        table.recover(fault)
    })
}

pub unsafe extern "C" fn fdb_transaction_add_conflict_range(
    transaction: *mut FdbTransaction,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
    kind: c_int,
) -> c_int {
    let errand = match kind {
        0 => Ok(RangeErrand::NoteRead),
        1 => Ok(RangeErrand::ClaimWrite),
        _ => Err(ErrorCode::CLIENT_INVALID_OPERATION),
    };
    let range = unsafe { range(begin, begin_len, end, end_len) };
    let errand = errand.and_then(|errand| range.map(|range| (errand, range)));
    status(errand.map(|(errand, range)| {
        unsafe { &*transaction }
            .note(move |transaction| transaction.attempt().guard(&range, errand));
    }))
}

pub unsafe extern "C" fn fdb_transaction_get_estimated_range_size_bytes(
    transaction: *mut FdbTransaction,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
) -> *mut FdbFuture {
    match unsafe { range(begin, begin_len, end, end_len) } {
        Err(error) => settled(Err(error)),
        Ok(range) => unsafe { &*transaction }.ask(move |transaction| {
            let bytes = transaction.estimated_bytes(&range);
            bytes.map_ok(Value::Int64).boxed_local()
        }),
    }
}

pub unsafe extern "C" fn fdb_transaction_get_range_split_points(
    transaction: *mut FdbTransaction,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
    chunk: i64,
) -> *mut FdbFuture {
    match unsafe { range(begin, begin_len, end, end_len) } {
        Err(error) => settled(Err(error)),
        Ok(range) => unsafe { &*transaction }.ask(move |transaction| {
            let points = transaction.attempt().split_points(&range, chunk);
            points.map_ok(Value::from).boxed_local()
        }),
    }
}
