use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{uid::Uid, wire::Writer};
use crustacean_blob::{
    container::Zstd,
    migration::{Logs, Phase, Remainder},
};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_exported::exported;
use crustacean_granules::{
    depot::Connection,
    manifest::{Archive, Knobs, Shelf, holds_rows},
    migrating::{
        Assignment, Halt, LogShelf, LogSpan, Portioned, Post, Question, Refusal, Reply, Rhythm,
        SplitAnswer, Unsupported, log_folder, migrate,
    },
    paging::PageRows,
    regions::Portion,
    restoration::{Restoration, Status},
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::{FlowDatabase, FlowTransaction, RawTransaction},
    depot::{FlowOpener, FlowStore},
    flow::{Outcome, RawCompletion, RawOperation, Text, finished, sought, started},
    granule::{FlowZstd, RawText},
    host::{FlowFile, FlowHost},
    management::{FlowOffice, OFFICE},
    memory::{Items, Span},
};

type RawStore = c_void;
type RawMigrator = c_void;
type RawCall = c_void;
type RawNames = c_void;

const NOWHERE: FlowHost = FlowHost { id: [0, 0] };
const BROKEN: Fault = Fault::ABANDONED;
const UNSUPPORTED: Fault = Fault::genuine(ErrorCode::UNSUPPORTED_OPERATION);

#[repr(C)]
struct RawCallView {
    kind: u32,
    range: Span,
    bytes: i64,
    requester: [u64; 2],
}

#[repr(C)]
struct RawAnswer {
    amount: i64,
    keys: Items<Items<u8>>,
    more: i32,
}

#[repr(C)]
struct RawPortion {
    range: Span,
    since: i64,
}

#[repr(C)]
struct RawLogs {
    first: i64,
    end: i64,
    first_given: i32,
    end_given: i32,
}

unsafe extern "C-unwind" {
    fn crustacean_depot_list(store: *const RawStore) -> *mut RawOperation;
    fn crustacean_depot_list_view(names: *const RawNames) -> Items<RawText>;
    fn crustacean_depot_list_drop(names: *mut RawNames);
    fn crustacean_granule_log_folders(base: Items<u8>) -> *mut RawOperation;
    fn crustacean_blob_migrator_drop(migrator: *mut RawMigrator);
    fn crustacean_blob_migrator_address(migrator: *mut RawMigrator) -> *mut c_void;
    fn crustacean_error_text(code: i32) -> *mut c_void;
    fn crustacean_blob_migrator_health(migrator: *mut RawMigrator) -> *mut RawOperation;
    fn crustacean_blob_migrator_halt(migrator: *mut RawMigrator) -> *mut RawOperation;
    fn crustacean_blob_migrator_question(migrator: *mut RawMigrator) -> *mut RawOperation;
    fn crustacean_blob_migrator_unsupported(migrator: *mut RawMigrator) -> *mut RawOperation;
    fn crustacean_migrator_call_view(call: *const RawCall) -> RawCallView;
    fn crustacean_migrator_call_answer(call: *const RawCall, answer: *const RawAnswer);
    fn crustacean_migrator_call_refuse(call: *const RawCall, outcome: Outcome);
    fn crustacean_migrator_call_drop(call: *mut RawCall);
    fn crustacean_blob_migrator_join(migrator: *mut RawMigrator) -> *mut RawOperation;
    fn crustacean_blob_migrator_ownership(migrator: *mut RawMigrator) -> *mut c_void;
    fn crustacean_transaction_raw_read_version(
        transaction: *mut RawTransaction,
    ) -> *mut RawOperation;
    fn crustacean_blob_migrator_describe(
        migrator: *mut RawMigrator,
        folder: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_blob_migrator_logs_take(logs: *mut RawLogs) -> RawLogs;
    fn crustacean_blob_migrator_covers(
        migrator: *mut RawMigrator,
        first: i64,
        last: i64,
        portions: Items<RawPortion>,
    ) -> *mut RawOperation;
    fn crustacean_blob_migrator_replay(
        migrator: *mut RawMigrator,
        tag: Items<u8>,
        folder: Items<u8>,
        portions: Items<RawPortion>,
        target: i64,
    ) -> *mut RawOperation;
}

struct Names(*mut RawNames);

impl Drop for Names {
    fn drop(&mut self) {
        unsafe { crustacean_depot_list_drop(self.0) };
    }
}

impl From<Names> for Vec<String> {
    fn from(names: Names) -> Self {
        let view = unsafe { crustacean_depot_list_view(names.0) };
        unsafe { view.unaligned() }
            .map(|name| String::from_utf8_lossy(unsafe { name.as_slice() }).into_owned())
            .collect()
    }
}

async fn read_whole(opening: Operation<u64>) -> Result<Bytes, Fault> {
    let file = FlowFile::received(opening.await?)?;
    let length = crustacean_storage::host::File::size(&file).await?;
    file.read_up_to(length as usize, 0).await
}

impl Shelf for FlowStore {
    fn list(&self) -> Operation<Vec<String>> {
        started(unsafe { crustacean_depot_list(self.raw()) })
            .map_ok(|names| Names(names as *mut RawNames).into())
            .boxed_local()
    }

    fn read_whole(&self, name: &str) -> Operation<Bytes> {
        read_whole(self.opening(name)).boxed_local()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_granule_manifest_holds_rows(path: Items<u8>) -> i32 {
    let path = String::from_utf8_lossy(unsafe { path.as_slice() });
    i32::from(holds_rows(&path))
}

unsafe fn restoration(
    database: NonNull<c_void>,
    range: Span,
    rows: i32,
) -> Restoration<FlowHost, FlowDatabase> {
    Restoration {
        host: NOWHERE,
        database: unsafe { FlowDatabase::retained(database) },
        range: unsafe { range.to_range() },
        page: PageRows(rows),
    }
}

const STATUS_PROTOCOL: u64 = crustacean_granules::records::PROTOCOL;

#[exported]
pub unsafe extern "C-unwind" fn crustacean_granule_restore_progress(
    database: NonNull<c_void>,
    range: Span,
    rows: i32,
    completion: RawCompletion,
) -> u64 {
    let restoration = unsafe { restoration(database, range, rows) };
    completion.run(async move {
        let progress = restoration.progress().await?;
        Ok(progress.map_or_else(Bytes::new, |progress| {
            Writer::default()
                .u64(STATUS_PROTOCOL)
                .range(&progress.range)
                .bytes(&progress.status.fields())
                .finish()
        }))
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_granule_restore_target(
    database: NonNull<c_void>,
    range: Span,
    rows: i32,
    otherwise: Version,
    completion: RawCompletion,
) -> u64 {
    let restoration = unsafe { restoration(database, range, rows) };
    completion.run(async move { restoration.target(otherwise).await.map(|target| target.0) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_granule_restore_advance(
    database: NonNull<c_void>,
    range: Span,
    rows: i32,
    status: Items<u8>,
    expected: i32,
    completion: RawCompletion,
) -> u64 {
    let restoration = unsafe { restoration(database, range, rows) };
    let status = Status::decoded(unsafe { status.as_slice() });
    let expected = u32::try_from(expected).ok().and_then(Phase::new);
    completion.run(async move { restoration.advance(status?, expected).await })
}

#[repr(C)]
pub struct RawManifestKnobs {
    page_rows: i32,
    file_bytes: i64,
    chunk_bytes: i64,
    kept: i64,
    location: Items<u8>,
}

impl RawManifestKnobs {
    pub unsafe fn to_knobs(&self) -> Knobs {
        Knobs {
            page: PageRows(self.page_rows),
            file_bytes: self.file_bytes,
            chunk_bytes: self.chunk_bytes as usize,
            kept: self.kept as usize,
            location: unsafe { self.location.to_bytes() },
        }
    }
}

#[derive(Clone)]
pub struct Clerk(FlowHost);

impl Clerk {
    pub fn of(id: Uid) -> Self {
        Self(FlowHost { id: id.0 })
    }
}

pub fn explained(fault: Fault) -> String {
    let text = Text::received(unsafe { crustacean_error_text(fault.code.0) });
    String::from_utf8_lossy(&text.to_vec()).into_owned()
}

impl Hosted for Clerk {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0
    }
}

impl Zstd for Clerk {
    fn compress(&self, plain: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        FlowZstd.compress(plain)
    }

    fn expand(&self, packed: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        FlowZstd.expand(packed)
    }
}

impl LogShelf for Clerk {
    fn latest_folder(&self, base: &Bytes) -> Operation<Option<Bytes>> {
        sought(unsafe { crustacean_granule_log_folders(base.as_ref().into()) })
            .map_ok(|folder| folder.map(Bytes::from))
            .boxed_local()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_granule_log_folder(
    base: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let base = unsafe { base.to_bytes() };
    completion.run(async move { log_folder(&Clerk(NOWHERE), base).await })
}

struct OwnedMigrator(*mut RawMigrator);

impl Drop for OwnedMigrator {
    fn drop(&mut self) {
        unsafe { crustacean_blob_migrator_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowMigrator {
    clerk: Clerk,
    database: FlowDatabase,
    migrator: Rc<OwnedMigrator>,
}

impl FlowMigrator {
    fn raw(&self) -> *mut RawMigrator {
        self.migrator.0
    }
}

impl Hosted for FlowMigrator {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        self.clerk.host()
    }
}

impl Zstd for FlowMigrator {
    fn compress(&self, plain: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        self.clerk.compress(plain)
    }

    fn expand(&self, packed: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        self.clerk.expand(packed)
    }
}

impl LogShelf for FlowMigrator {
    fn latest_folder(&self, base: &Bytes) -> Operation<Option<Bytes>> {
        self.clerk.latest_folder(base)
    }
}

pub struct FlowReply(*mut RawCall);

impl Drop for FlowReply {
    fn drop(&mut self) {
        unsafe { crustacean_migrator_call_drop(self.0) };
    }
}

impl FlowReply {
    fn answer(&self, answer: &RawAnswer) {
        unsafe { crustacean_migrator_call_answer(self.0, answer) };
    }

    fn amount(&self, amount: i64) {
        self.answer(&RawAnswer {
            amount,
            keys: Items::NONE,
            more: 0,
        });
    }

    fn turn_away(&self, refusal: Refusal) {
        let fault = match refusal {
            Refusal::Elsewhere => BROKEN,
            Refusal::Unsupported | Refusal::Delayed => UNSUPPORTED,
        };
        unsafe { crustacean_migrator_call_refuse(self.0, Outcome::from(fault)) };
    }
}

impl Reply<Version> for FlowReply {
    fn send(self, version: Version) {
        self.amount(version.0);
    }

    fn refuse(self, refusal: Refusal) {
        self.turn_away(refusal);
    }
}

impl Reply<i64> for FlowReply {
    fn send(self, bytes: i64) {
        self.amount(bytes);
    }

    fn refuse(self, refusal: Refusal) {
        self.turn_away(refusal);
    }
}

impl Reply<()> for FlowReply {
    fn send(self, _done: ()) {
        self.amount(0);
    }

    fn refuse(self, refusal: Refusal) {
        self.turn_away(refusal);
    }
}

impl Reply<SplitAnswer> for FlowReply {
    fn send(self, splits: SplitAnswer) {
        let keys: Vec<Items<u8>> = splits.keys.iter().map(|key| key.as_ref().into()).collect();
        self.answer(&RawAnswer {
            amount: 0,
            keys: Items::from(&keys[..]),
            more: i32::from(splits.remainder == Remainder::More),
        });
    }

    fn refuse(self, refusal: Refusal) {
        self.turn_away(refusal);
    }
}

struct Letter {
    view: RawCallView,
    reply: FlowReply,
}

fn opened(operation: *mut RawOperation) -> Operation<Letter> {
    started(operation)
        .map_ok(|call| {
            let reply = FlowReply(call as *mut RawCall);
            Letter {
                view: unsafe { crustacean_migrator_call_view(reply.0) },
                reply,
            }
        })
        .boxed_local()
}

const SHARDS: u32 = 0;
const LOAD: u32 = 1;
const SPLITS: u32 = 2;
const TOTAL: u32 = 3;
const SPLIT_POINTS: u32 = 5;
const QUEUE_METRICS: u32 = 6;
const RANGE_READS: u32 = 10;

fn raw_portions(portions: &[Portioned]) -> Vec<RawPortion> {
    portions
        .iter()
        .map(|portion| RawPortion {
            range: Span::from(&portion.range),
            since: portion.since.0,
        })
        .collect()
}

impl Post for FlowMigrator {
    type Database = FlowDatabase;
    type Office = FlowOffice;
    type Opener = FlowOpener;
    type Reply = FlowReply;

    fn id(&self) -> Uid {
        Uid(self.host().id)
    }

    fn database(&self) -> &FlowDatabase {
        &self.database
    }

    fn office(&self) -> &FlowOffice {
        &OFFICE
    }

    fn address(&self) -> String {
        let address = Text::received(unsafe { crustacean_blob_migrator_address(self.raw()) });
        String::from_utf8_lossy(&address.to_vec()).into_owned()
    }

    fn explain(&self, fault: Fault) -> String {
        explained(fault)
    }

    fn answer_health_checks(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_migrator_health(self.raw()) })
    }

    fn next_halt(&self) -> Operation<Halt<FlowReply>> {
        opened(unsafe { crustacean_blob_migrator_halt(self.raw()) })
            .map_ok(|letter| Halt {
                by: Uid(letter.view.requester),
                reply: letter.reply,
            })
            .boxed_local()
    }

    fn next_question(&self) -> Operation<Question<FlowReply>> {
        opened(unsafe { crustacean_blob_migrator_question(self.raw()) })
            .map_ok(|Letter { view, reply }| match view.kind {
                SHARDS => Question::Shards(reply),
                LOAD => Question::Load(unsafe { view.range.to_range() }, reply),
                SPLITS => Question::Splits(unsafe { view.range.to_range() }, view.bytes, reply),
                TOTAL => Question::Total(reply),
                _ => Question::Engine(reply),
            })
            .boxed_local()
    }

    fn next_unsupported(&self) -> Operation<Unsupported<FlowReply>> {
        opened(unsafe { crustacean_blob_migrator_unsupported(self.raw()) })
            .map_ok(|Letter { view, reply }| Unsupported {
                refusal: match view.kind {
                    SPLIT_POINTS | RANGE_READS => Refusal::Elsewhere,
                    QUEUE_METRICS => Refusal::Delayed,
                    _ => Refusal::Unsupported,
                },
                reply,
            })
            .boxed_local()
    }

    fn join_storage(&self) -> Operation<()> {
        finished(unsafe { crustacean_blob_migrator_join(self.raw()) })
    }

    fn ownership(&self) -> Bytes {
        Text::received(unsafe { crustacean_blob_migrator_ownership(self.raw()) })
            .to_vec()
            .into()
    }

    fn raw_read_version(&self, transaction: &FlowTransaction) -> Operation<Version> {
        started(unsafe { crustacean_transaction_raw_read_version(transaction.raw()) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn describe_logs(&self, folder: &Bytes) -> Operation<LogSpan> {
        started(unsafe { crustacean_blob_migrator_describe(self.raw(), folder.as_ref().into()) })
            .map_ok(|logs| {
                let logs = unsafe { crustacean_blob_migrator_logs_take(logs as *mut RawLogs) };
                LogSpan {
                    first: (logs.first_given != 0).then_some(Version(logs.first)),
                    end: (logs.end_given != 0).then_some(Version(logs.end)),
                }
            })
            .boxed_local()
    }

    fn covers(&self, logs: Logs, ranges: &[Portioned]) -> Operation<bool> {
        let portions = raw_portions(ranges);
        let portions = Items::from(&portions[..]);
        started(unsafe {
            crustacean_blob_migrator_covers(self.raw(), logs.first.0, logs.last.0, portions)
        })
        .map_ok(|covered| covered != 0)
        .boxed_local()
    }

    fn replay(
        &self,
        tag: &str,
        folder: &Bytes,
        ranges: &[Portioned],
        target: Version,
    ) -> Operation<Version> {
        let portions = raw_portions(ranges);
        started(unsafe {
            crustacean_blob_migrator_replay(
                self.raw(),
                tag.as_bytes().into(),
                folder.as_ref().into(),
                Items::from(&portions[..]),
                target.0,
            )
        })
        .map_ok(|version| Version(version as i64))
        .boxed_local()
    }
}

#[repr(C)]
pub struct RawRhythm {
    check: f64,
    retries: i32,
    most_splits: i64,
    rows: i32,
    bytes: i32,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_blob_migrator_serve(
    migrator: *mut RawMigrator,
    database: NonNull<c_void>,
    id: Uid,
    rhythm: &RawRhythm,
    knobs: &RawManifestKnobs,
    logs: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let post = FlowMigrator {
        clerk: Clerk::of(id),
        database: unsafe { FlowDatabase::retained(database) },
        migrator: Rc::new(OwnedMigrator(migrator)),
    };
    let rhythm = Rhythm {
        check: rhythm.check,
        retries: rhythm.retries,
        most_splits: rhythm.most_splits as usize,
        portion: Portion {
            rows: rhythm.rows,
            bytes: Some(rhythm.bytes),
        },
    };
    let (knobs, logs) = unsafe { (knobs.to_knobs(), logs.to_bytes()) };
    let connection = Connection::at(FlowOpener, &knobs.location);
    completion.run(async move {
        let archive = Archive {
            host: post.clone(),
            database: post.database.clone(),
            connection: Rc::new(connection?),
            knobs,
        };
        migrate(Assignment {
            post,
            rhythm,
            logs,
            archive,
        })
        .await
    })
}
