use std::{
    ffi::c_void,
    ptr::NonNull,
    rc::{Rc, Weak},
};

use bytes::Bytes;
use crustacean_backup::{
    assignment::{Assignment, Era},
    messages::{Audience, Message, Moment},
    progress::Epoch,
    services::{
        Cluster, Container, Cursor, Gauged, Gauges, Keyring, LogFile, LogName, Logs, Peeked,
        Recovery,
    },
    state::Knobs,
    uid::Uid,
    worker::Worker,
};
use crustacean_core::{tag::Tag, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    backup::RawTag,
    database::FlowDatabase,
    flow::{Outcome, RawCompletion, RawOperation, Text, finished, started},
    host::FlowHost,
    memory::Items,
};

type RawCluster = c_void;
type RawLogs = c_void;
type RawCursor = c_void;
type RawArena = c_void;
type RawKeyring = c_void;
type RawContainer = c_void;
type RawFile = c_void;

#[repr(C)]
struct RawRecovery {
    epoch: u64,
    started: i32,
    stage: i32,
}

#[repr(C)]
struct RawMessage {
    version: i64,
    sub: u32,
    for_recovery: i32,
    text: Items<u8>,
}

#[repr(C)]
pub struct RawGauges {
    saved: i64,
    known_committed: i64,
    queued: i64,
    buffered_bytes: i64,
    available_bytes: i64,
}

type Exposed = Weak<dyn Gauged>;

#[repr(C)]
struct RawGauged {
    context: *mut c_void,
    read: unsafe extern "C-unwind" fn(*mut c_void) -> RawGauges,
    drop: unsafe extern "C-unwind" fn(*mut c_void),
}

unsafe extern "C-unwind" {
    fn crustacean_cluster_drop(cluster: *mut RawCluster);
    fn crustacean_cluster_recovery(cluster: *mut RawCluster) -> RawRecovery;
    fn crustacean_cluster_log_servers(cluster: *mut RawCluster) -> *mut c_void;
    fn crustacean_cluster_changed(cluster: *mut RawCluster) -> *mut RawOperation;
    fn crustacean_cluster_logs(cluster: *mut RawCluster) -> *mut RawLogs;
    fn crustacean_cluster_known_committed(cluster: *mut RawCluster) -> *mut RawOperation;
    fn crustacean_cluster_answer_health_checks(cluster: *mut RawCluster) -> *mut RawOperation;
    fn crustacean_cluster_announce_finished(
        cluster: *mut RawCluster,
        epoch: u64,
    ) -> *mut RawOperation;
    fn crustacean_cluster_container(cluster: *mut RawCluster, job: Uid) -> *mut RawOperation;
    fn crustacean_cluster_keyring(
        cluster: *mut RawCluster,
        sealed: *const Items<u8>,
        count: usize,
    ) -> *mut RawOperation;
    fn crustacean_cluster_expose(cluster: *mut RawCluster, gauged: RawGauged);
    fn crustacean_keyring_open(keyring: *mut RawKeyring, sealed: Items<u8>) -> Outcome;
    fn crustacean_keyring_drop(keyring: *mut RawKeyring);
    fn crustacean_logs_clone(logs: *mut RawLogs) -> *mut RawLogs;
    fn crustacean_logs_drop(logs: *mut RawLogs);
    fn crustacean_logs_same(first: *mut RawLogs, second: *mut RawLogs) -> i32;
    fn crustacean_logs_oldest_epoch(logs: *mut RawLogs) -> u64;
    fn crustacean_logs_pop(logs: *mut RawLogs, through: i64, tag: RawTag);
    fn crustacean_logs_peek(logs: *mut RawLogs, id: Uid, from: i64, tag: RawTag) -> *mut RawCursor;
    fn crustacean_cursor_drop(cursor: *mut RawCursor);
    fn crustacean_backup_cursor_more(cursor: *mut RawCursor) -> *mut RawOperation;
    fn crustacean_cursor_has_message(cursor: *mut RawCursor) -> i32;
    fn crustacean_cursor_new_chunk(
        cursor: *mut RawCursor,
        previous: *mut RawArena,
    ) -> *mut RawArena;
    fn crustacean_cursor_take(cursor: *mut RawCursor) -> RawMessage;
    fn crustacean_cursor_reached(cursor: *mut RawCursor) -> i64;
    fn crustacean_cursor_known_committed(cursor: *mut RawCursor) -> i64;
    fn crustacean_arena_size(arena: *mut RawArena) -> i64;
    fn crustacean_arena_drop(arena: *mut RawArena);
    fn crustacean_container_clone(container: *mut RawContainer) -> *mut RawContainer;
    fn crustacean_container_drop(container: *mut RawContainer);
    fn crustacean_container_create_log(
        container: *mut RawContainer,
        begin: i64,
        end: i64,
        block_bytes: i32,
        worker: u16,
        workers: i32,
    ) -> *mut RawOperation;
    fn crustacean_backup_file_drop(file: *mut RawFile);
    fn crustacean_backup_file_name(file: *mut RawFile) -> *mut c_void;
    fn crustacean_backup_file_size(file: *mut RawFile) -> i64;
    fn crustacean_backup_file_append(file: *mut RawFile, contents: Items<u8>) -> *mut RawOperation;
    fn crustacean_backup_file_finish(file: *mut RawFile) -> *mut RawOperation;
}

struct OwnedCluster(NonNull<RawCluster>);

impl Drop for OwnedCluster {
    fn drop(&mut self) {
        unsafe { crustacean_cluster_drop(self.0.as_ptr()) };
    }
}

#[derive(Clone)]
struct FlowCluster {
    id: Uid,
    host: FlowHost,
    database: FlowDatabase,
    owned: Rc<OwnedCluster>,
}

impl FlowCluster {
    fn raw(&self) -> *mut RawCluster {
        self.owned.0.as_ptr()
    }
}

unsafe extern "C-unwind" fn read_gauges(exposed: *mut c_void) -> RawGauges {
    let exposed = unsafe { &*exposed.cast::<Exposed>() };
    let gauges = exposed.upgrade().map(|gauged| gauged.gauges());
    let of = |field: fn(&Gauges) -> i64| gauges.as_ref().map_or(0, field);
    RawGauges {
        saved: of(|gauges| gauges.saved.0),
        known_committed: of(|gauges| gauges.known_committed.0),
        queued: of(|gauges| gauges.queued as i64),
        buffered_bytes: of(|gauges| gauges.buffered_bytes),
        available_bytes: of(|gauges| gauges.available_bytes),
    }
}

unsafe extern "C-unwind" fn drop_gauges(exposed: *mut c_void) {
    drop(unsafe { Box::from_raw(exposed.cast::<Exposed>()) });
}

impl Cluster for FlowCluster {
    type Host = FlowHost;
    type Database = FlowDatabase;
    type Logs = FlowLogs;
    type Container = FlowContainer;
    type Keyring = FlowKeyring;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn database(&self) -> &FlowDatabase {
        &self.database
    }

    fn recovery(&self) -> Recovery {
        let recovery = unsafe { crustacean_cluster_recovery(self.raw()) };
        match recovery.started {
            0 => Recovery::Starting,
            _ => Recovery::Reached {
                epoch: Epoch(recovery.epoch),
                stage: recovery.stage,
            },
        }
    }

    fn log_servers(&self) -> Bytes {
        Text::received(unsafe { crustacean_cluster_log_servers(self.raw()) })
            .to_vec()
            .into()
    }

    fn changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_cluster_changed(self.raw()) })
    }

    fn logs(&self) -> Option<FlowLogs> {
        let logs = NonNull::new(unsafe { crustacean_cluster_logs(self.raw()) });
        logs.map(|raw| FlowLogs { id: self.id, raw })
    }

    fn known_committed(&self) -> Operation<Version> {
        started(unsafe { crustacean_cluster_known_committed(self.raw()) })
            .map_ok(|version| Version(version as i64))
            .boxed_local()
    }

    fn answer_health_checks(&self) -> Operation<()> {
        finished(unsafe { crustacean_cluster_answer_health_checks(self.raw()) })
    }

    fn announce_finished(&self, epoch: Epoch) -> Operation<()> {
        finished(unsafe { crustacean_cluster_announce_finished(self.raw(), epoch.0) })
    }

    fn container(&self, job: Uid) -> Operation<Option<FlowContainer>> {
        started(unsafe { crustacean_cluster_container(self.raw(), job) })
            .map_ok(|container| NonNull::new(container as *mut RawContainer).map(FlowContainer))
            .boxed_local()
    }

    fn keyring(&self, sealed: &[Bytes]) -> Operation<FlowKeyring> {
        let sealed: Vec<Items<u8>> = sealed.iter().map(|text| text.as_ref().into()).collect();
        started(unsafe { crustacean_cluster_keyring(self.raw(), sealed.as_ptr(), sealed.len()) })
            .map_ok(|keyring| FlowKeyring(keyring as *mut RawKeyring))
            .boxed_local()
    }

    fn expose(&self, gauged: Exposed) {
        let gauged = RawGauged {
            context: Box::into_raw(Box::new(gauged)).cast(),
            read: read_gauges,
            drop: drop_gauges,
        };
        unsafe { crustacean_cluster_expose(self.raw(), gauged) };
    }
}

struct FlowKeyring(*mut RawKeyring);

impl Keyring for FlowKeyring {
    fn open(&self, sealed: &Bytes) -> Result<Bytes, Fault> {
        unsafe { crustacean_keyring_open(self.0, sealed.as_ref().into()) }
            .result()
            .map(|opened| Text::received(opened as *mut c_void).to_vec().into())
    }
}

impl Drop for FlowKeyring {
    fn drop(&mut self) {
        unsafe { crustacean_keyring_drop(self.0) };
    }
}

struct FlowLogs {
    id: Uid,
    raw: NonNull<RawLogs>,
}

impl Clone for FlowLogs {
    fn clone(&self) -> Self {
        let raw = NonNull::new(unsafe { crustacean_logs_clone(self.raw.as_ptr()) });
        Self {
            id: self.id,
            raw: raw.expect("a clone is allocated"),
        }
    }
}

impl PartialEq for FlowLogs {
    fn eq(&self, other: &Self) -> bool {
        unsafe { crustacean_logs_same(self.raw.as_ptr(), other.raw.as_ptr()) != 0 }
    }
}

impl Drop for FlowLogs {
    fn drop(&mut self) {
        unsafe { crustacean_logs_drop(self.raw.as_ptr()) };
    }
}

impl Logs for FlowLogs {
    type Cursor = FlowCursor;

    fn oldest_epoch(&self) -> Epoch {
        Epoch(unsafe { crustacean_logs_oldest_epoch(self.raw.as_ptr()) })
    }

    fn peek(&self, from: Version, tag: Tag) -> FlowCursor {
        FlowCursor {
            raw: unsafe { crustacean_logs_peek(self.raw.as_ptr(), self.id, from.0, tag.into()) },
        }
    }

    fn pop(&self, through: Version, tag: Tag) {
        unsafe { crustacean_logs_pop(self.raw.as_ptr(), through.0, tag.into()) };
    }
}

struct Arena(NonNull<RawArena>);

impl Drop for Arena {
    fn drop(&mut self) {
        unsafe { crustacean_arena_drop(self.0.as_ptr()) };
    }
}

#[derive(Clone, Default)]
struct FlowChunk(Option<Rc<Arena>>);

impl FlowChunk {
    fn raw(&self) -> *mut RawArena {
        self.0
            .as_ref()
            .map_or(std::ptr::null_mut(), |arena| arena.0.as_ptr())
    }
}

struct ArenaText {
    text: Items<u8>,
    _chunk: FlowChunk,
}

unsafe impl Send for ArenaText {}

impl AsRef<[u8]> for ArenaText {
    fn as_ref(&self) -> &[u8] {
        unsafe { self.text.as_slice() }
    }
}

struct FlowCursor {
    raw: *mut RawCursor,
}

impl Drop for FlowCursor {
    fn drop(&mut self) {
        unsafe { crustacean_cursor_drop(self.raw) };
    }
}

impl Cursor for FlowCursor {
    type Chunk = FlowChunk;

    fn more(&self) -> Operation<()> {
        finished(unsafe { crustacean_backup_cursor_more(self.raw) })
    }

    fn peeked(&self, previous: &FlowChunk) -> Peeked<FlowChunk> {
        let arena =
            || NonNull::new(unsafe { crustacean_cursor_new_chunk(self.raw, previous.raw()) });
        match unsafe { crustacean_cursor_has_message(self.raw) } {
            0 => Peeked::Exhausted,
            _ => arena().map_or(Peeked::SameChunk, |arena| Peeked::NewChunk {
                bytes: unsafe { crustacean_arena_size(arena.as_ptr()) },
                chunk: FlowChunk(Some(Rc::new(Arena(arena)))),
            }),
        }
    }

    fn take(&self, chunk: &FlowChunk) -> Message {
        let taken = unsafe { crustacean_cursor_take(self.raw) };
        Message {
            at: Moment {
                version: Version(taken.version),
                sub: taken.sub,
            },
            audience: match taken.for_recovery {
                0 => Audience::Storage,
                _ => Audience::Recovery,
            },
            text: Bytes::from_owner(ArenaText {
                text: taken.text,
                _chunk: chunk.clone(),
            }),
        }
    }

    fn reached(&self) -> Version {
        Version(unsafe { crustacean_cursor_reached(self.raw) })
    }

    fn known_committed(&self) -> Version {
        Version(unsafe { crustacean_cursor_known_committed(self.raw) })
    }
}

pub struct FlowContainer(NonNull<RawContainer>);

impl Clone for FlowContainer {
    fn clone(&self) -> Self {
        let raw = NonNull::new(unsafe { crustacean_container_clone(self.0.as_ptr()) });
        Self(raw.expect("a clone is allocated"))
    }
}

impl Drop for FlowContainer {
    fn drop(&mut self) {
        unsafe { crustacean_container_drop(self.0.as_ptr()) };
    }
}

impl FlowContainer {
    pub fn received(container: NonNull<c_void>) -> Self {
        Self(container.cast())
    }

    pub fn raw(&self) -> *mut c_void {
        self.0.as_ptr().cast()
    }
}

impl Container for FlowContainer {
    type File = FlowLogFile;

    fn create(&self, name: LogName) -> Operation<FlowLogFile> {
        started(unsafe {
            crustacean_container_create_log(
                self.0.as_ptr(),
                name.begin.0,
                name.end.0,
                name.block_bytes,
                name.worker,
                name.workers,
            )
        })
        .map_ok(FlowLogFile::received)
        .boxed_local()
    }
}

struct OwnedFile(*mut RawFile);

impl Drop for OwnedFile {
    fn drop(&mut self) {
        unsafe { crustacean_backup_file_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowLogFile(Rc<OwnedFile>);

impl FlowLogFile {
    pub fn received(file: u64) -> Self {
        Self(Rc::new(OwnedFile(file as *mut RawFile)))
    }

    pub fn raw(&self) -> *mut RawFile {
        self.0.0
    }
}

impl LogFile for FlowLogFile {
    fn name(&self) -> String {
        let name = Text::received(unsafe { crustacean_backup_file_name(self.raw()) });
        String::from_utf8_lossy(&name.to_vec()).into_owned()
    }

    fn size(&self) -> i64 {
        unsafe { crustacean_backup_file_size(self.raw()) }
    }

    fn append(&self, contents: Bytes) -> Operation<()> {
        let appended = finished(unsafe {
            crustacean_backup_file_append(self.raw(), contents.as_ref().into())
        });
        appended.inspect(move |_| drop(contents)).boxed_local()
    }

    fn finish(&self) -> Operation<()> {
        finished(unsafe { crustacean_backup_file_finish(self.raw()) })
    }
}

const NO_END: i64 = -1;

#[repr(C)]
pub struct RawAssignment {
    id: Uid,
    tag: RawTag,
    total_tags: i32,
    start: i64,
    end: i64,
    recruited: u64,
    epoch: u64,
}

impl From<RawAssignment> for Assignment {
    fn from(raw: RawAssignment) -> Self {
        Self {
            id: raw.id,
            tag: raw.tag.into(),
            total_tags: raw.total_tags,
            start: Version(raw.start),
            era: match raw.end {
                NO_END => Era::Current,
                last => Era::Past {
                    last: Version(last),
                },
            },
            recruited: Epoch(raw.recruited),
            epoch: Epoch(raw.epoch),
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_backup_serve(
    cluster: NonNull<c_void>,
    database: NonNull<c_void>,
    assignment: RawAssignment,
    knobs: Knobs,
    completion: RawCompletion,
) -> u64 {
    let assignment = Assignment::from(assignment);
    let cluster = FlowCluster {
        id: assignment.id,
        host: FlowHost {
            id: assignment.id.0,
        },
        database: unsafe { FlowDatabase::retained(database) },
        owned: Rc::new(OwnedCluster(cluster)),
    };
    let served: Operation<()> = Worker::serve(cluster, assignment, knobs)
        .map(|served: Result<(), Fault>| served)
        .boxed_local();
    completion.run(served)
}
