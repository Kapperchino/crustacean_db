use std::fmt;

use anyhow::{Context, Result, anyhow};
use bytes::{BufMut, Bytes, BytesMut};
use crustacean_core::version::Version;

use crate::{
    address::RequestStream,
    builder::Slots,
    domain::Flag,
    greeting::ProtocolVersion,
    identity::Identified,
    interface::common::Void,
    layout::Shape,
    message::Fields,
    packet::{decode, encode},
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
    value::{Member, Value, choose, chosen},
};

#[derive(Clone, Debug, PartialEq)]
pub enum KnobValue {
    Int(i32),
    Double(f64),
    Long(i64),
    Bool(Flag),
    Text(Bytes),
}

impl fmt::Display for KnobValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Int(value) => write!(formatter, "int:{value}"),
            Self::Double(value) => write!(formatter, "double:{value:.6}"),
            Self::Long(value) => write!(formatter, "int64_t:{value}"),
            Self::Bool(value) => write!(formatter, "bool:{}", *value as u8),
            Self::Text(value) => write!(formatter, "string:{}", String::from_utf8_lossy(value)),
        }
    }
}

impl Member for KnobValue {
    const SHAPES: &'static [Shape] = Shape::UNION;

    fn save(&self, slots: &mut Slots<'_>) {
        match self {
            Self::Int(value) => choose(slots, 0, value),
            Self::Double(value) => choose(slots, 1, value),
            Self::Long(value) => choose(slots, 2, value),
            Self::Bool(value) => choose(slots, 3, value),
            Self::Text(value) => choose(slots, 4, value),
        }
    }

    fn load(fields: &mut Fields<'_>) -> Result<Self> {
        let choice = chosen(fields)?;
        let (message, at) = (fields.message(), choice.at);
        match choice.alternative.context("a knob holds nothing")? {
            0 => i32::fetch(message, at).map(Self::Int),
            1 => f64::fetch(message, at).map(Self::Double),
            2 => i64::fetch(message, at).map(Self::Long),
            3 => Flag::fetch(message, at).map(Self::Bool),
            4 => Bytes::fetch(message, at).map(Self::Text),
            other => Err(anyhow!("a knob has no kind {other}")),
        }
    }
}

table!(StoredKnob = 9297109 => { value: KnobValue });

table!(KnobKey = 5918726 => { class: Option<Bytes>, knob: Bytes });

table!(KnobMutation = 7219528 => { key: KnobKey, value: Option<StoredKnob> });

table!(CommitAnnotation => { timestamp: f64, description: Bytes });

table!(VersionedMutation => { version: Version, mutation: KnobMutation });

table!(VersionedAnnotation => { version: Version, annotation: CommitAnnotation });

table!(SnapshotEntry => { key: KnobKey, value: StoredKnob });

const VERSION: usize = 8;

pub trait Document: Identified + Member {
    fn document(&self) -> Bytes {
        let body = encode(self).finish();
        let mut document = BytesMut::with_capacity(VERSION + body.len());
        document.put_u64_le(ProtocolVersion::PLAIN.0);
        document.extend_from_slice(&body);
        document.freeze()
    }

    fn read(document: &Bytes) -> Result<Self> {
        (document.len() > VERSION)
            .then(|| document.slice(VERSION..))
            .context("a document starts with its version")
            .and_then(decode)
    }
}

impl Document for StoredKnob {}
impl Document for KnobMutation {}

table!(ConfigGeneration => { committed: Version, live: Version });

table!(GenerationReply = 2934851 => { generation: ConfigGeneration });

table!(GenerationRequest = 138941 => {
    coordinators: u64,
    last_seen: Option<Version>,
    reply: ReplyPromise<GenerationReply>,
});

table!(KnobReply = 2034110 => { value: Option<StoredKnob> });

table!(KnobRequest = 923040 => {
    coordinators: u64,
    generation: ConfigGeneration,
    key: KnobKey,
    reply: ReplyPromise<KnobReply>,
});

table!(KnobCommitRequest = 103841 => {
    coordinators: u64,
    generation: ConfigGeneration,
    mutations: Vec<KnobMutation>,
    annotation: CommitAnnotation,
    reply: ReplyPromise<Void>,
});

table!(KnobClassesReply = 5309618 => { classes: Vec<Bytes> });

table!(KnobClassesRequest = 7163400 => {
    coordinators: u64,
    generation: ConfigGeneration,
});

table!(KnobNamesReply = 4109852 => { names: Vec<Bytes> });

table!(KnobNamesRequest = 987410 => {
    coordinators: u64,
    generation: ConfigGeneration,
    class: Option<Bytes>,
    reply: ReplyPromise<KnobNamesReply>,
});

table!(SnapshotAndChangesReply = 1734095 => {
    version: Version,
    snapshot: Vec<SnapshotEntry>,
    changes: Vec<VersionedMutation>,
    annotations: Vec<VersionedAnnotation>,
});

table!(SnapshotAndChangesRequest = 294811 => {
    reply: ReplyPromise<SnapshotAndChangesReply>,
    most_recent: Version,
});

table!(ChangesReply = 234859 => {
    changes: Vec<VersionedMutation>,
    annotations: Vec<VersionedAnnotation>,
});

table!(ChangesRequest = 178935 => {
    last_seen: Version,
    most_recent: Version,
    reply: ReplyPromise<ChangesReply>,
});

table!(CompactRequest = 568910 => { version: Version, reply: ReplyPromise<Void> });

table!(RollforwardRequest = 678894 => {
    rollback: Option<Version>,
    last_known: Version,
    target: Version,
    mutations: Vec<VersionedMutation>,
    annotations: Vec<VersionedAnnotation>,
    special_zero_quorum: Flag,
    reply: ReplyPromise<Void>,
});

table!(CommittedVersionReply = 9214735 => {
    registered: Flag,
    last_compacted: Version,
    last_live: Version,
    last_committed: Version,
});

table!(CommittedVersionRequest = 1093472 => { reply: ReplyPromise<CommittedVersionReply> });

table!(LockRequest = 1867800 => { coordinators: u64, reply: ReplyPromise<Void> });

table!(KnobClassSet => { classes: Vec<Bytes> });

table!(RegisteredReply = 12041047 => { registered: Flag, last_seen: Version });

table!(RegisteredRequest = 6921417 => { reply: ReplyPromise<RegisteredReply> });

table!(ReadyReply = 7032251 => {});

table!(ReadyRequest = 7402862 => {
    coordinators: u64,
    snapshot: Vec<SnapshotEntry>,
    snapshot_version: Version,
    live_version: Version,
    reply: ReplyPromise<ReadyReply>,
});

table!(KnobSnapshotReply = 8701984 => {});

table!(KnobSnapshotRequest = 10911925 => {
    version: Version,
    snapshot: Vec<SnapshotEntry>,
    restart_delay: f64,
    reply: ReplyPromise<KnobSnapshotReply>,
});

table!(KnobChangesReply = 4014928 => {});

table!(KnobChangesRequest = 601281 => {
    most_recent: Version,
    changes: Vec<VersionedMutation>,
    restart_delay: f64,
    reply: ReplyPromise<KnobChangesReply>,
});

table!(BroadcastInterface => {
    id: Uid,
    snapshot: RequestStream,
    changes: RequestStream,
    registered: RequestStream,
    ready: RequestStream,
});

requests! {
    GenerationRequest -> GenerationReply,
    KnobRequest -> KnobReply,
    KnobCommitRequest -> Void,
    KnobNamesRequest -> KnobNamesReply,
    SnapshotAndChangesRequest -> SnapshotAndChangesReply,
    ChangesRequest -> ChangesReply,
    CompactRequest -> Void,
    RollforwardRequest -> Void,
    CommittedVersionRequest -> CommittedVersionReply,
    LockRequest -> Void,
    RegisteredRequest -> RegisteredReply,
    ReadyRequest -> ReadyReply,
    KnobSnapshotRequest -> KnobSnapshotReply,
    KnobChangesRequest -> KnobChangesReply,
}
