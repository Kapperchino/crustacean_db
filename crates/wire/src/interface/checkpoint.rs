use bytes::Bytes;
use crustacean_core::{key::KeyRange, protocol::Row, version::Version};

use crate::{codes, reply::ReplyPromise, requests, table, uid::Uid};

codes!(CheckpointFormat: i16 => {
    Invalid = 0,
    DataMoveRocksColumnFamily = 1,
    RocksDb = 2,
    RocksDbKeyValues = 3,
});

codes!(CheckpointState: i16 => {
    Invalid = 0,
    Pending = 1,
    Complete = 2,
    Deleting = 3,
    Failed = 4,
});

table!(CheckpointMetadata = 13804342 => {
    version: Version,
    ranges: Vec<KeyRange>,
    format: CheckpointFormat,
    state: CheckpointState,
    id: Uid,
    sources: Vec<Uid>,
    serialized: Bytes,
    action: Option<Uid>,
    bytes_sample_file: Option<Bytes>,
    folder: Bytes,
});

table!(DataMoveMetadata = 13804362 => {
    id: Uid,
    version: Version,
    ranges: Vec<KeyRange>,
    priority: i32,
    sources: Vec<Uid>,
    destinations: Vec<Uid>,
    checkpoints: Vec<Uid>,
    phase: i16,
    mode: i8,
});

table!(GetCheckpointRequest = 13804343 => {
    version: Version,
    ranges: Vec<KeyRange>,
    format: CheckpointFormat,
    action: Option<Uid>,
    reply: ReplyPromise<CheckpointMetadata>,
});

table!(FetchCheckpointReply = 13804345 => {
    acknowledge: Option<Uid>,
    sequence: u16,
    token: Bytes,
    data: Bytes,
});

table!(FetchCheckpointRequest = 13804344 => {
    checkpoint: Uid,
    token: Bytes,
    reply: ReplyPromise<FetchCheckpointReply>,
});

table!(FetchCheckpointKeyValuesReply = 13804353 => {
    acknowledge: Option<Uid>,
    sequence: u16,
    rows: Vec<Row>,
});

table!(FetchCheckpointKeyValuesRequest = 13804354 => {
    checkpoint: Uid,
    range: KeyRange,
    reply: ReplyPromise<FetchCheckpointKeyValuesReply>,
});

requests! {
    GetCheckpointRequest -> CheckpointMetadata,
    FetchCheckpointRequest -> FetchCheckpointReply,
    FetchCheckpointKeyValuesRequest -> FetchCheckpointKeyValuesReply,
}
