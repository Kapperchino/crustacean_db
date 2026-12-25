use bytes::Bytes;
use crustacean_core::{tag::Tag, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};

use crate::{database::Database, messages::Message, progress::Epoch, uid::Uid};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recovery {
    Starting,
    Reached { epoch: Epoch, stage: i32 },
}

pub struct Gauges {
    pub saved: Version,
    pub known_committed: Version,
    pub queued: usize,
    pub buffered_bytes: i64,
    pub available_bytes: i64,
}

pub trait Gauged {
    fn gauges(&self) -> Gauges;
}

pub trait Cluster: Clone + 'static {
    type Host: Host;
    type Database: Database;
    type Logs: Logs;
    type Container: Container;
    type Keyring: Keyring;

    fn host(&self) -> &Self::Host;
    fn database(&self) -> &Self::Database;
    fn recovery(&self) -> Recovery;
    fn log_servers(&self) -> Bytes;
    fn changed(&self) -> Operation<()>;
    fn logs(&self) -> Option<Self::Logs>;
    fn known_committed(&self) -> Operation<Version>;
    fn answer_health_checks(&self) -> Operation<()>;
    fn announce_finished(&self, epoch: Epoch) -> Operation<()>;
    fn container(&self, job: Uid) -> Operation<Option<Self::Container>>;
    fn keyring(&self, sealed: &[Bytes]) -> Operation<Self::Keyring>;
    fn expose(&self, gauged: std::rc::Weak<dyn Gauged>);
}

pub trait Logs: Clone + PartialEq + 'static {
    type Cursor: Cursor;

    fn oldest_epoch(&self) -> Epoch;
    fn peek(&self, from: Version, tag: Tag) -> Self::Cursor;
    fn pop(&self, through: Version, tag: Tag);
}

pub enum Peeked<C> {
    Exhausted,
    SameChunk,
    NewChunk { chunk: C, bytes: i64 },
}

pub trait Cursor: 'static {
    type Chunk: Clone + Default + 'static;

    fn more(&self) -> Operation<()>;
    fn peeked(&self, previous: &Self::Chunk) -> Peeked<Self::Chunk>;
    fn take(&self, chunk: &Self::Chunk) -> Message;
    fn reached(&self) -> Version;
    fn known_committed(&self) -> Version;
}

pub trait Keyring: 'static {
    fn open(&self, sealed: &Bytes) -> Result<Bytes, Fault>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogName {
    pub begin: Version,
    pub end: Version,
    pub block_bytes: i32,
    pub worker: u16,
    pub workers: i32,
}

pub trait Container: Clone + 'static {
    type File: LogFile;

    fn create(&self, name: LogName) -> Operation<Self::File>;
}

pub trait LogFile: Clone + 'static {
    fn name(&self) -> String;
    fn size(&self) -> i64;
    fn append(&self, contents: Bytes) -> Operation<()>;
    fn finish(&self) -> Operation<()>;
}
