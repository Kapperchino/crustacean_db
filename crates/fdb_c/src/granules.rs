use std::{
    ffi::{c_char, c_int, c_void},
    slice,
};

use bytes::Bytes;
use crustacean_blob::{
    boundary::{Change, Mutation, Window},
    container::{Cipher, Unwrapping, Zstd},
    deltas,
    loading::{Loader, Portion, Stored, load_all},
    purge::Reach,
    snapshot,
};
use crustacean_cipher::key::{Details, Salt, Seal};
use crustacean_core::{
    error::ErrorCode,
    interval::Interval,
    key::{KeyRange, successor},
    protocol::Row,
    version::Version,
};
use crustacean_encryption::key::{CheckValue, DomainId, KeyId};
use crustacean_granules::cipher::{CipherKey, CipherKeys, Unlocked};
use crustacean_knobs::table;
use crustacean_native_client::blob_ranges::{Verdict, Wish};
use crustacean_native_database::{
    blob_ranges, database::NativeDatabase, granules::Summary, tenant::NativeTenant,
};
use crustacean_runtime::host::Operation;
use crustacean_wire::interface::{
    granules::{BlobFilePointer, BlobGranuleChunk, GranuleCipherKey, GranuleCipherKeys},
    proxy::MutationRecord,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    convert::bytes,
    database::FdbDatabase,
    future::{FdbFuture, FdbKey, FdbKeyValue, RowArray, Value, owned, ready},
    network::{ClientMode, client_mode},
    offstage::Offstage,
    options,
    tenant::FdbTenant,
    transaction::{FdbTransaction, range},
};

const LATEST: i64 = -2;

#[repr(C, packed(4))]
#[derive(Clone, Copy)]
pub struct FdbKeyRange {
    begin: FdbKey,
    end: FdbKey,
}

impl From<&KeyRange> for FdbKeyRange {
    fn from(range: &KeyRange) -> Self {
        Self {
            begin: range.begin().into(),
            end: range.end().into(),
        }
    }
}

pub struct RangeArray {
    _ranges: Vec<KeyRange>,
    pub entries: Vec<FdbKeyRange>,
}

impl From<Vec<KeyRange>> for RangeArray {
    fn from(ranges: Vec<KeyRange>) -> Self {
        Self {
            entries: ranges.iter().map(FdbKeyRange::from).collect(),
            _ranges: ranges,
        }
    }
}

#[repr(C, packed(4))]
#[derive(Clone, Copy)]
pub struct FdbGranuleSummary {
    keys: FdbKeyRange,
    snapshot_version: i64,
    snapshot_size: i64,
    delta_version: i64,
    delta_size: i64,
}

impl From<&Summary> for FdbGranuleSummary {
    fn from(summary: &Summary) -> Self {
        Self {
            keys: (&summary.keys).into(),
            snapshot_version: summary.snapshot_version.0,
            snapshot_size: summary.snapshot_bytes,
            delta_version: summary.delta_version.0,
            delta_size: summary.delta_bytes,
        }
    }
}

pub struct SummaryArray {
    _summaries: Vec<Summary>,
    pub entries: Vec<FdbGranuleSummary>,
}

impl From<Vec<Summary>> for SummaryArray {
    fn from(summaries: Vec<Summary>) -> Self {
        Self {
            entries: summaries.iter().map(FdbGranuleSummary::from).collect(),
            _summaries: summaries,
        }
    }
}

#[repr(C, packed(4))]
#[derive(Clone, Copy)]
pub struct FdbTenantPrefix {
    present: c_int,
    prefix: FdbKey,
}

#[repr(C, packed(4))]
#[derive(Clone, Copy)]
struct FdbEncryptionKey {
    domain: i64,
    base_key: u64,
    check_value: u32,
    salt: u64,
    key: FdbKey,
}

impl From<&GranuleCipherKey> for FdbEncryptionKey {
    fn from(key: &GranuleCipherKey) -> Self {
        Self {
            domain: key.domain,
            base_key: key.id,
            check_value: key.check_value,
            salt: key.salt,
            key: (&key.key).into(),
        }
    }
}

#[repr(C, packed(4))]
#[derive(Clone, Copy)]
pub struct FdbEncryptionContext {
    present: c_int,
    text: FdbEncryptionKey,
    text_check_value: u32,
    header: FdbEncryptionKey,
    header_check_value: u32,
    vector: FdbKey,
}

impl From<Option<&GranuleCipherKeys>> for FdbEncryptionContext {
    fn from(keys: Option<&GranuleCipherKeys>) -> Self {
        let empty = Bytes::new();
        let nothing = GranuleCipherKey {
            domain: 0,
            id: 0,
            check_value: 0,
            salt: 0,
            key: empty.clone(),
        };
        let text = keys.map_or(&nothing, |keys| &keys.text);
        let header = keys.map_or(&nothing, |keys| &keys.header);
        let vector = keys.map_or(&empty, |keys| &keys.initialization_vector);
        Self {
            present: c_int::from(keys.is_some()),
            text: text.into(),
            text_check_value: text.check_value,
            header: header.into(),
            header_check_value: header.check_value,
            vector: vector.into(),
        }
    }
}

#[repr(C, packed(4))]
#[derive(Clone, Copy)]
struct FdbFilePointer {
    name: FdbKey,
    offset: i64,
    length: i64,
    whole_length: i64,
    version: i64,
    encryption: FdbEncryptionContext,
}

impl From<&BlobFilePointer> for FdbFilePointer {
    fn from(file: &BlobFilePointer) -> Self {
        Self {
            name: (&file.name).into(),
            offset: file.offset,
            length: file.length,
            whole_length: file.full_length,
            version: file.version.0,
            encryption: file.cipher_keys.as_ref().into(),
        }
    }
}

#[repr(C, packed(4))]
#[derive(Clone, Copy)]
pub struct FdbGranuleMutation {
    kind: u8,
    version: i64,
    first: FdbKey,
    second: FdbKey,
}

const SET: u8 = 0;
const CLEAR_RANGE: u8 = 1;

#[repr(C, packed(4))]
#[derive(Clone, Copy)]
pub struct FdbFileDescription {
    keys: FdbKeyRange,
    has_snapshot: c_int,
    snapshot: FdbFilePointer,
    delta_count: c_int,
    deltas: *const FdbFilePointer,
    mutation_count: c_int,
    mutations: *const FdbGranuleMutation,
    tenant: FdbTenantPrefix,
}

pub struct MutationArray {
    _records: Vec<MutationRecord>,
    entries: Vec<FdbGranuleMutation>,
}

impl FromIterator<(Version, MutationRecord)> for MutationArray {
    fn from_iter<I: IntoIterator<Item = (Version, MutationRecord)>>(mutations: I) -> Self {
        let (versions, records): (Vec<Version>, Vec<MutationRecord>) =
            mutations.into_iter().unzip();
        let entries = versions.iter().zip(&records);
        let entries = entries.map(|(version, record)| FdbGranuleMutation {
            kind: record.kind,
            version: version.0,
            first: (&record.first).into(),
            second: (&record.second).into(),
        });
        Self {
            entries: entries.collect(),
            _records: records,
        }
    }
}

struct Annex {
    _keys: KeyRange,
    deltas: Vec<FdbFilePointer>,
    mutations: MutationArray,
}

fn within(prefix: usize, mutation: &MutationRecord) -> MutationRecord {
    let MutationRecord {
        kind,
        first,
        second,
    } = mutation.expanded();
    let bare = |key: Bytes| key.slice(prefix.min(key.len())..);
    MutationRecord {
        kind,
        first: bare(first),
        second: match kind {
            CLEAR_RANGE => bare(second),
            _ => second,
        },
    }
}

pub struct GranuleArray {
    chunks: Vec<BlobGranuleChunk>,
    _annexes: Vec<Annex>,
    pub entries: Vec<FdbFileDescription>,
}

fn described(chunk: &BlobGranuleChunk) -> (Annex, FdbFileDescription) {
    let prefix = chunk.tenant_prefix.as_ref().map_or(0, Bytes::len);
    let bare = |key: &Bytes| key.slice(prefix.min(key.len())..);
    let (begin, end) = (bare(chunk.range.begin()), bare(chunk.range.end()));
    let keys = KeyRange::new(begin, end).unwrap_or_else(|_| chunk.range.clone());
    let mutations = chunk.new_deltas.mutations.iter().flat_map(|group| {
        let mutations = group.mutations.iter();
        mutations.map(|mutation| (group.version, within(prefix, mutation)))
    });
    let mutations: MutationArray = mutations.collect();
    let nowhere = BlobFilePointer {
        name: Bytes::new(),
        offset: 0,
        length: 0,
        full_length: 0,
        version: Version(0),
        cipher_keys: None,
    };
    let empty = Bytes::new();
    let annex = Annex {
        mutations,
        deltas: chunk.delta_files.iter().map(FdbFilePointer::from).collect(),
        _keys: keys,
    };
    let description = FdbFileDescription {
        keys: (&annex._keys).into(),
        has_snapshot: c_int::from(chunk.snapshot_file.is_some()),
        snapshot: chunk.snapshot_file.as_ref().unwrap_or(&nowhere).into(),
        delta_count: annex.deltas.len() as c_int,
        deltas: annex.deltas.as_ptr(),
        mutation_count: annex.mutations.entries.len() as c_int,
        mutations: annex.mutations.entries.as_ptr(),
        tenant: FdbTenantPrefix {
            present: c_int::from(chunk.tenant_prefix.is_some()),
            prefix: chunk.tenant_prefix.as_ref().unwrap_or(&empty).into(),
        },
    };
    (annex, description)
}

impl From<Vec<BlobGranuleChunk>> for GranuleArray {
    fn from(chunks: Vec<BlobGranuleChunk>) -> Self {
        let (annexes, entries) = chunks.iter().map(described).unzip();
        Self {
            _annexes: annexes,
            entries,
            chunks,
        }
    }
}

impl GranuleArray {
    pub fn chunks(&self) -> &[BlobGranuleChunk] {
        &self.chunks
    }
}

pub enum Found {
    Rows(RowArray),
    Mutations(MutationArray),
}

pub struct FdbResult(Result<Found, ErrorCode>);

fn resulting(outcome: Result<Found, ErrorCode>) -> *mut FdbResult {
    Box::into_raw(Box::new(FdbResult(outcome)))
}

type StartLoad = unsafe extern "C" fn(*const c_char, c_int, i64, i64, i64, *mut c_void) -> i64;
type GetLoad = unsafe extern "C" fn(i64, *mut c_void) -> *const u8;
type FreeLoad = unsafe extern "C" fn(i64, *mut c_void);

#[repr(C)]
#[derive(Clone, Copy)]
pub struct GranuleContext {
    user: *mut c_void,
    start_load: StartLoad,
    get_load: GetLoad,
    free_load: FreeLoad,
    skip_materialization: c_int,
    parallelism: c_int,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    Planned,
    Read,
}

impl GranuleContext {
    pub fn stage(&self) -> Stage {
        match self.skip_materialization {
            0 => Stage::Read,
            _ => Stage::Planned,
        }
    }
}

impl Loader for GranuleContext {
    fn start(&self, stored: &Stored<'_>) -> i64 {
        let name = [stored.name, b"\0"].concat();
        let (offset, length, whole) = (stored.offset, stored.length, stored.whole_length);
        let size = stored.name.len() as c_int;
        unsafe { (self.start_load)(name.as_ptr().cast(), size, offset, length, whole, self.user) }
    }

    fn contents(&self, load: i64, length: usize) -> Option<&[u8]> {
        let data = unsafe { (self.get_load)(load, self.user) };
        (!data.is_null()).then(|| unsafe { slice::from_raw_parts(data, length) })
    }

    fn release(&self, load: i64) {
        unsafe { (self.free_load)(load, self.user) };
    }
}

struct NoCompression;

impl Zstd for NoCompression {
    fn compress(&self, _: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        Err(ErrorCode::UNSUPPORTED_OPERATION)
    }

    fn expand(&self, _: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        Err(ErrorCode::UNSUPPORTED_OPERATION)
    }
}

type Unlocking = Option<Unlocked<Offstage>>;

fn cipher_key(key: &GranuleCipherKey) -> CipherKey {
    CipherKey {
        seal: Seal {
            details: Details {
                domain: DomainId(key.domain),
                key: KeyId(key.id),
                salt: Salt(key.salt),
            },
            check: CheckValue(key.check_value),
        },
        base: key.key.clone(),
    }
}

fn unlocked(keys: Option<&GranuleCipherKeys>) -> Result<Unlocking, ErrorCode> {
    let unlock = |keys: &GranuleCipherKeys| {
        let keys = CipherKeys {
            text: cipher_key(&keys.text),
            header: cipher_key(&keys.header),
            vector: keys.initialization_vector.clone(),
        };
        keys.unlocked(&Offstage).map_err(|fault| fault.code)
    };
    keys.map(unlock).transpose()
}

fn as_cipher(unlocking: &Unlocking) -> Option<&dyn Cipher> {
    unlocking.as_ref().map(|cipher| cipher as &dyn Cipher)
}

struct Preparation {
    range: KeyRange,
    prefix: usize,
    snapshot: Unlocking,
    deltas: Vec<Unlocking>,
    recent: Vec<(Version, MutationRecord)>,
}

impl Preparation {
    fn of(chunk: &BlobGranuleChunk, keys: &KeyRange) -> Result<Self, ErrorCode> {
        let keys_of = |file: &BlobFilePointer| unlocked(file.cipher_keys.as_ref());
        let snapshot = chunk.snapshot_file.as_ref();
        let recent = chunk.new_deltas.mutations.iter().flat_map(|group| {
            let mutations = group.mutations.iter();
            mutations.map(|mutation| (group.version, mutation.expanded()))
        });
        Ok(Self {
            range: wanted(chunk, keys)?,
            prefix: chunk.tenant_prefix.as_ref().map_or(0, Bytes::len),
            snapshot: snapshot.map(keys_of).transpose()?.flatten(),
            deltas: chunk
                .delta_files
                .iter()
                .map(keys_of)
                .collect::<Result<_, _>>()?,
            recent: recent.collect(),
        })
    }

    fn portion<'a>(&'a self, chunk: &'a BlobGranuleChunk) -> Result<Portion<'a>, ErrorCode> {
        let deltas = chunk.delta_files.iter().zip(&self.deltas);
        let recent = self.recent.iter().map(|(version, record)| {
            Ok(Mutation {
                version: *version,
                change: changed(record)?,
            })
        });
        Ok(Portion {
            included: chunk.included_version,
            range: Interval::new(self.range.begin(), self.range.end())?,
            snapshot: chunk
                .snapshot_file
                .as_ref()
                .map(|file| stored(file, &self.snapshot)),
            deltas: deltas.map(|(file, cipher)| stored(file, cipher)).collect(),
            recent: recent.collect::<Result<_, ErrorCode>>()?,
        })
    }
}

fn stored<'a>(file: &'a BlobFilePointer, unlocking: &'a Unlocking) -> Stored<'a> {
    Stored {
        name: &file.name,
        offset: file.offset,
        length: file.length,
        whole_length: file.full_length,
        version: file.version,
        cipher: as_cipher(unlocking),
    }
}

fn changed(record: &MutationRecord) -> Result<Change<'_>, ErrorCode> {
    match record.kind {
        SET => Ok(Change::Set {
            key: &record.first,
            value: &record.second,
        }),
        CLEAR_RANGE => Interval::new(&record.first, &record.second).map(Change::clear),
        _ => Err(ErrorCode::INTERNAL_ERROR),
    }
}

fn wanted(chunk: &BlobGranuleChunk, keys: &KeyRange) -> Result<KeyRange, ErrorCode> {
    match &chunk.tenant_prefix {
        None => Ok(keys.clone()),
        Some(prefix) => {
            let within = |key: &Bytes| Bytes::from([&prefix[..], key].concat());
            KeyRange::new(within(keys.begin()), within(keys.end()))
        }
    }
}

fn materialized(
    chunks: &[BlobGranuleChunk],
    keys: &KeyRange,
    window: Window,
    context: &GranuleContext,
) -> Result<RowArray, ErrorCode> {
    let prepared = chunks.iter().map(|chunk| Preparation::of(chunk, keys));
    let prepared: Vec<Preparation> = prepared.collect::<Result<_, _>>()?;
    let portions = prepared.iter().zip(chunks);
    let portions = portions.map(|(prepared, chunk)| prepared.portion(chunk));
    let portions: Vec<Portion> = portions.collect::<Result<_, _>>()?;
    let mut prefixes = prepared.iter().map(|prepared| prepared.prefix);
    let most = options::book()
        .knobs()
        .get(&table::BG_MAX_GRANULE_PARALLELISM) as usize;
    let parallelism = (context.parallelism.max(1) as usize).min(most);
    let mut rows = Vec::new();
    load_all(
        &portions,
        window,
        parallelism,
        context,
        &NoCompression,
        |_, found| {
            let prefix = prefixes.next().unwrap_or_default();
            rows.extend(found.merged.rows.iter().map(|row| Row {
                key: Bytes::copy_from_slice(&row.key[prefix..]),
                value: Bytes::copy_from_slice(row.value),
            }));
        },
    )?;
    Ok(RowArray::complete(rows))
}

fn truth(verdict: Verdict) -> Value {
    Value::Boolean(verdict == Verdict::Done)
}

fn perhaps(version: i64) -> Option<Version> {
    (version != LATEST).then_some(Version(version))
}

struct Whereabouts {
    database: NativeDatabase,
    tenant: Option<NativeTenant>,
}

unsafe fn on_database(
    database: *mut FdbDatabase,
    question: impl FnOnce(Whereabouts) -> Operation<Value> + Send + 'static,
) -> *mut FdbFuture {
    unsafe { &*database }.inquire(move |database| {
        question(Whereabouts {
            database: database.clone(),
            tenant: None,
        })
    })
}

unsafe fn on_tenant(
    tenant: *mut FdbTenant,
    question: impl FnOnce(Whereabouts) -> Operation<Value> + Send + 'static,
) -> *mut FdbFuture {
    unsafe { &*tenant }.inquire(move |tenant| {
        question(Whereabouts {
            database: tenant.database().clone(),
            tenant: Some(tenant.clone()),
        })
    })
}

macro_rules! range_calls {
    ($(($handle:ty, $ask:ident) {
        $($name:ident($($extra:ident: $kind:ty),*) = $answer:expr;)*
    })*) => {
        $($(
            pub unsafe extern "C" fn $name(
                handle: *mut $handle,
                begin: *const u8,
                begin_len: c_int,
                end: *const u8,
                end_len: c_int,
                $($extra: $kind,)*
            ) -> *mut FdbFuture {
                match unsafe { range(begin, begin_len, end, end_len) } {
                    Err(error) => ready(Err(error)),
                    Ok(keys) => unsafe {
                        $ask(handle, move |place| $answer(place, keys, $($extra),*))
                    },
                }
            }
        )*)*
    };
}

fn mark(place: Whereabouts, keys: KeyRange) -> Operation<Value> {
    let Whereabouts { database, tenant } = place;
    let marking = blob_ranges::set_blobbified(database, tenant, keys, Wish::Mark);
    marking.map_ok(truth).boxed_local()
}

fn mark_and_wait(place: Whereabouts, keys: KeyRange) -> Operation<Value> {
    let Whereabouts { database, tenant } = place;
    let marking = blob_ranges::blobbify_and_wait(database, tenant, keys);
    marking.map_ok(truth).boxed_local()
}

fn unmark(place: Whereabouts, keys: KeyRange) -> Operation<Value> {
    let Whereabouts { database, tenant } = place;
    let marking = blob_ranges::set_blobbified(database, tenant, keys, Wish::Clear);
    marking.map_ok(truth).boxed_local()
}

fn list(place: Whereabouts, keys: KeyRange, limit: c_int) -> Operation<Value> {
    let Whereabouts { database, tenant } = place;
    let listing = blob_ranges::blobbified(database, tenant, keys, limit);
    listing
        .map_ok(|ranges| Value::Ranges(ranges.into()))
        .boxed_local()
}

fn verify(place: Whereabouts, keys: KeyRange, version: i64) -> Operation<Value> {
    let Whereabouts { database, tenant } = place;
    let verifying = blob_ranges::verified(database, tenant, keys, perhaps(version));
    verifying
        .map_ok(|version| Value::Int64(version.0))
        .boxed_local()
}

fn flush(place: Whereabouts, keys: KeyRange, compact: c_int, version: i64) -> Operation<Value> {
    let Whereabouts { database, tenant } = place;
    let afterwards = match compact {
        0 => blob_ranges::Afterwards::Nothing,
        _ => blob_ranges::Afterwards::Compact,
    };
    let flushing = blob_ranges::flushed(database, tenant, keys, perhaps(version), afterwards);
    flushing.map_ok(truth).boxed_local()
}

fn purge(place: Whereabouts, keys: KeyRange, version: i64, force: c_int) -> Operation<Value> {
    let Whereabouts { database, tenant } = place;
    let reach = match force {
        0 => Reach::Expired,
        _ => Reach::Everything,
    };
    let purging = blob_ranges::purged(database, tenant, keys, Version(version), reach);
    purging.map_ok(Value::Key).boxed_local()
}

fn outlast(place: Whereabouts, key: Bytes) -> Operation<Value> {
    let waiting = blob_ranges::purge_finished(place.database, key);
    waiting.map_ok(|()| Value::Nothing).boxed_local()
}

range_calls! {
    (FdbDatabase, on_database) {
        fdb_database_purge_blob_granules(version: i64, force: c_int) = purge;
        fdb_database_blobbify_range() = mark;
        fdb_database_blobbify_range_blocking() = mark_and_wait;
        fdb_database_unblobbify_range() = unmark;
        fdb_database_list_blobbified_ranges(limit: c_int) = list;
        fdb_database_verify_blob_range(version: i64) = verify;
        fdb_database_flush_blob_range(compact: c_int, version: i64) = flush;
    }
    (FdbTenant, on_tenant) {
        fdb_tenant_purge_blob_granules(version: i64, force: c_int) = purge;
        fdb_tenant_blobbify_range() = mark;
        fdb_tenant_blobbify_range_blocking() = mark_and_wait;
        fdb_tenant_unblobbify_range() = unmark;
        fdb_tenant_list_blobbified_ranges(limit: c_int) = list;
        fdb_tenant_verify_blob_range(version: i64) = verify;
        fdb_tenant_flush_blob_range(compact: c_int, version: i64) = flush;
    }
}

pub unsafe extern "C" fn fdb_database_wait_purge_granules_complete(
    database: *mut FdbDatabase,
    key: *const u8,
    key_len: c_int,
) -> *mut FdbFuture {
    let key = unsafe { bytes(key, key_len) };
    unsafe { on_database(database, move |place| outlast(place, key)) }
}

pub unsafe extern "C" fn fdb_tenant_wait_purge_granules_complete(
    tenant: *mut FdbTenant,
    key: *const u8,
    key_len: c_int,
) -> *mut FdbFuture {
    let key = unsafe { bytes(key, key_len) };
    unsafe { on_tenant(tenant, move |place| outlast(place, key)) }
}

pub unsafe extern "C" fn fdb_transaction_get_blob_granule_ranges(
    transaction: *mut FdbTransaction,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
    limit: c_int,
) -> *mut FdbFuture {
    match unsafe { range(begin, begin_len, end, end_len) } {
        Err(error) => ready(Err(error)),
        Ok(keys) => unsafe { &*transaction }.ask(move |transaction| {
            let ranges = transaction.attempt().granule_ranges(&keys, limit);
            ranges
                .map_ok(|ranges| Value::Ranges(ranges.into()))
                .boxed_local()
        }),
    }
}

pub unsafe extern "C" fn fdb_transaction_summarize_blob_granules(
    transaction: *mut FdbTransaction,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
    version: i64,
    limit: c_int,
) -> *mut FdbFuture {
    match unsafe { range(begin, begin_len, end, end_len) } {
        Err(error) => ready(Err(error)),
        Ok(keys) => unsafe { &*transaction }.ask(move |transaction| {
            let attempt = transaction.attempt();
            let summaries = attempt.granule_summaries(&keys, perhaps(version), limit);
            summaries
                .map_ok(|summaries| Value::Summaries(summaries.into()))
                .boxed_local()
        }),
    }
}

struct VersionSlot(*mut i64);

unsafe impl Send for VersionSlot {}

impl VersionSlot {
    fn fill(&self, version: Version) {
        if !self.0.is_null() {
            unsafe { *self.0 = version.0 };
        }
    }
}

pub unsafe extern "C" fn fdb_transaction_read_blob_granules_start(
    transaction: *mut FdbTransaction,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
    begin_version: i64,
    read_version: i64,
    out_read_version: *mut i64,
) -> *mut FdbFuture {
    let slot = VersionSlot(out_read_version);
    match unsafe { range(begin, begin_len, end, end_len) } {
        Err(error) => ready(Err(error)),
        Ok(keys) => unsafe { &*transaction }.ask(move |transaction| {
            let attempt = transaction.attempt();
            let window = crustacean_native_database::granules::Window {
                begin: Version(begin_version),
                end: perhaps(read_version),
            };
            let reading = attempt.granule_files(&keys, window);
            reading
                .map_ok(move |haul| {
                    slot.fill(haul.version);
                    Value::Granules(haul.chunks.into())
                })
                .boxed_local()
        }),
    }
}

pub unsafe extern "C" fn fdb_transaction_read_blob_granules_description(
    transaction: *mut FdbTransaction,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
    begin_version: i64,
    read_version: i64,
    out_read_version: *mut i64,
) -> *mut FdbFuture {
    unsafe {
        fdb_transaction_read_blob_granules_start(
            transaction,
            begin,
            begin_len,
            end,
            end_len,
            begin_version,
            read_version,
            out_read_version,
        )
    }
}

fn finished(
    future: &FdbFuture,
    keys: Result<KeyRange, ErrorCode>,
    window: Window,
    context: &GranuleContext,
) -> Result<Found, ErrorCode> {
    let mut chunks = Vec::new();
    let outcome = future.inspect(|value| match value {
        Value::Granules(granules) => {
            chunks = granules.chunks().to_vec();
            Some(())
        }
        _ => None,
    });
    match outcome {
        0 => materialized(&chunks, &keys?, window, context).map(Found::Rows),
        error => Err(ErrorCode(error)),
    }
}

pub unsafe extern "C" fn fdb_transaction_read_blob_granules_finish(
    _: *mut FdbTransaction,
    future: *mut FdbFuture,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
    begin_version: i64,
    read_version: i64,
    context: *mut GranuleContext,
) -> *mut FdbResult {
    let window = Window {
        since: Version(begin_version),
        until: Version(read_version),
    };
    let keys = unsafe { range(begin, begin_len, end, end_len) };
    let future = unsafe { owned(future) };
    resulting(finished(&future, keys, window, unsafe { &*context }))
}

pub unsafe extern "C" fn fdb_transaction_read_blob_granules(
    transaction: *mut FdbTransaction,
    begin: *const u8,
    begin_len: c_int,
    end: *const u8,
    end_len: c_int,
    begin_version: i64,
    read_version: i64,
    context: GranuleContext,
) -> *mut FdbResult {
    match (client_mode(), context.stage()) {
        (ClientMode::Direct, _) => resulting(Err(ErrorCode::UNSUPPORTED_OPERATION)),
        (ClientMode::MultiVersion, stage) => {
            let mut version = 0;
            let future = unsafe {
                fdb_transaction_read_blob_granules_start(
                    transaction,
                    begin,
                    begin_len,
                    end,
                    end_len,
                    begin_version,
                    read_version,
                    &raw mut version,
                )
            };
            let future = unsafe { owned(future) };
            let outcome = future.outcome();
            resulting(match (outcome, stage) {
                (Err(error), _) => Err(error),
                (Ok(()), Stage::Read) => {
                    let window = Window {
                        since: Version(begin_version),
                        until: Version(version),
                    };
                    let keys = unsafe { range(begin, begin_len, end, end_len) };
                    finished(&future, keys, window, &context)
                }
                (Ok(()), Stage::Planned) => Err(ErrorCode::BLOB_GRANULE_NOT_MATERIALIZED),
            })
        }
    }
}

unsafe fn heard_key(key: &FdbEncryptionKey) -> GranuleCipherKey {
    GranuleCipherKey {
        domain: key.domain,
        id: key.base_key,
        check_value: key.check_value,
        salt: key.salt,
        key: unsafe { key.key.bytes() },
    }
}

struct Parsing<'a> {
    contents: &'a [u8],
    prefix: usize,
    cipher: Unlocking,
}

impl Parsing<'_> {
    unsafe fn new(
        contents: *const u8,
        len: c_int,
        tenant: *const FdbTenantPrefix,
        encryption: *const FdbEncryptionContext,
    ) -> Result<Self, ErrorCode> {
        let (tenant, encryption) = unsafe { (*tenant, *encryption) };
        let keys = (encryption.present != 0).then(|| unsafe {
            GranuleCipherKeys {
                text: heard_key(&{ encryption.text }),
                header: heard_key(&{ encryption.header }),
                initialization_vector: { encryption.vector }.bytes(),
            }
        });
        let prefix = (tenant.present != 0).then(|| unsafe { { tenant.prefix }.bytes().len() });
        Ok(Self {
            contents: unsafe { slice::from_raw_parts(contents, len.max(0) as usize) },
            prefix: prefix.unwrap_or_default(),
            cipher: unlocked(keys.as_ref())?,
        })
    }

    fn unwrapping(&self) -> Unwrapping<'_> {
        Unwrapping {
            zstd: &NoCompression,
            cipher: as_cipher(&self.cipher),
        }
    }

    fn rows(&self) -> Result<Found, ErrorCode> {
        let everything = Interval::new(b"", b"\xff")?;
        let chunks = snapshot::open(self.contents, everything, self.unwrapping())?;
        let rows = snapshot::rows(&chunks, everything)?;
        let rows = rows.iter().map(|row| Row {
            key: Bytes::copy_from_slice(&row.key[self.prefix..]),
            value: Bytes::copy_from_slice(row.value),
        });
        Ok(Found::Rows(RowArray::complete(rows.collect())))
    }

    fn mutations(&self) -> Result<Found, ErrorCode> {
        let chunks = deltas::open_whole(self.contents, self.unwrapping())?;
        let bare = |key: &[u8]| Bytes::copy_from_slice(&key[self.prefix..]);
        let history = deltas::history(&chunks)?;
        let mutations = history.iter().map(|Mutation { version, change }| {
            let (kind, first, second) = match change {
                Change::Set { key, value } => (SET, bare(key), Bytes::copy_from_slice(value)),
                Change::ClearKey(key) => (CLEAR_RANGE, bare(key), successor(&bare(key))),
                Change::ClearRange(range) => (CLEAR_RANGE, bare(range.begin()), bare(range.end())),
            };
            let record = MutationRecord {
                kind,
                first,
                second,
            };
            (*version, record)
        });
        Ok(Found::Mutations(mutations.collect()))
    }
}

pub unsafe extern "C" fn fdb_readbg_parse_snapshot_file(
    contents: *const u8,
    len: c_int,
    tenant: *const FdbTenantPrefix,
    encryption: *const FdbEncryptionContext,
) -> *mut FdbResult {
    let parsing = unsafe { Parsing::new(contents, len, tenant, encryption) };
    resulting(parsing.and_then(|parsing| parsing.rows()))
}

pub unsafe extern "C" fn fdb_readbg_parse_delta_file(
    contents: *const u8,
    len: c_int,
    tenant: *const FdbTenantPrefix,
    encryption: *const FdbEncryptionContext,
) -> *mut FdbResult {
    let parsing = unsafe { Parsing::new(contents, len, tenant, encryption) };
    resulting(parsing.and_then(|parsing| parsing.mutations()))
}

pub unsafe extern "C" fn fdb_result_destroy(result: *mut FdbResult) {
    match result.is_null() {
        true => (),
        false => drop(unsafe { Box::from_raw(result) }),
    }
}

pub unsafe extern "C" fn fdb_result_get_keyvalue_array(
    result: *mut FdbResult,
    out_entries: *mut *const FdbKeyValue,
    out_count: *mut c_int,
    out_more: *mut c_int,
) -> c_int {
    let FdbResult(outcome) = unsafe { &*result };
    match outcome {
        Err(error) => error.0,
        Ok(Found::Mutations(_)) => ErrorCode::CLIENT_INVALID_OPERATION.0,
        Ok(Found::Rows(rows)) => {
            unsafe {
                *out_entries = rows.entries().as_ptr();
                *out_count = rows.entries().len() as c_int;
                *out_more = 0;
            }
            0
        }
    }
}

pub unsafe extern "C" fn fdb_result_get_bg_mutations_array(
    result: *mut FdbResult,
    out_mutations: *mut *const FdbGranuleMutation,
    out_count: *mut c_int,
) -> c_int {
    let FdbResult(outcome) = unsafe { &*result };
    match outcome {
        Err(error) => error.0,
        Ok(Found::Rows(_)) => ErrorCode::CLIENT_INVALID_OPERATION.0,
        Ok(Found::Mutations(mutations)) => {
            unsafe {
                *out_mutations = mutations.entries.as_ptr();
                *out_count = mutations.entries.len() as c_int;
            }
            0
        }
    }
}
