use bytes::Bytes;
use crustacean_core::{key::KeyRange, tag::Tag, version::Version};

use crate::{
    codes,
    domain::Flag,
    interface::{common::Void, log::StorageBytes, settings::EncryptionMode},
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
};

table!(UpdateCommitCostRequest = 4159439 => {
    ratekeeper: Uid,
    post_time: f64,
    elapsed: f64,
    busiest_tag: Bytes,
    operations: i32,
    cost: u64,
    total_write_costs: u64,
    reported: Flag,
    reply: ReplyPromise<Void>,
});

codes!(ShardState: i8 => {
    NotAssigned = 0,
    Adding = 1,
    ReadWritePending = 2,
    ReadWrite = 3,
    MovingIn = 4,
    Error = 5,
});

table!(StorageServerShard = 4028358 => {
    range: KeyRange,
    version: Version,
    id: u64,
    desired_id: u64,
    state: ShardState,
    move_in: Option<Uid>,
});

codes!(ShardWait: i32 => {
    NoWait = 0,
    Fetching = 1,
    Readable = 2,
});

table!(GetShardStateReply = 0 => {
    first: Version,
    second: Version,
    shards: Vec<StorageServerShard>,
});

table!(GetShardStateRequest = 15860168 => {
    range: KeyRange,
    wait: ShardWait,
    reply: ReplyPromise<GetShardStateReply>,
    include_physical_shard: Flag,
});

table!(BusyTag = 4528694 => { tag: Bytes, rate: f64, fractional_busyness: f64 });

table!(StorageQueuingMetricsReply = 7633366 => {
    local_time: f64,
    instance: i64,
    bytes_durable: i64,
    bytes_input: i64,
    version: Version,
    storage: StorageBytes,
    durable_version: Version,
    cpu_usage: f64,
    disk_usage: f64,
    local_rate_limit: f64,
    busiest_tags: Vec<BusyTag>,
});

table!(StorageQueuingMetricsRequest = 3978640 => {
    reply: ReplyPromise<StorageQueuingMetricsReply>,
});

table!(GetHotShardsReply = 3828140 => { shards: Vec<KeyRange> });

table!(GetHotShardsRequest = 3828141 => { reply: ReplyPromise<GetHotShardsReply> });

table!(RangeCheckSum = 3828142 => { range: KeyRange, version: Version, value: Bytes });

table!(GetStorageCheckSumReply = 3828143 => { check_sums: Vec<RangeCheckSum>, method: u8 });

table!(RangeAtVersion => { range: KeyRange, version: Option<Version> });

table!(GetStorageCheckSumRequest = 3828144 => {
    ranges: Vec<RangeAtVersion>,
    action: Option<Uid>,
    method: u8,
    reply: ReplyPromise<GetStorageCheckSumReply>,
});

table!(TagSince => { version: Version, tag: Tag });

table!(StorageServerRejoinInfoReply = 9469225 => {
    version: Version,
    tag: Tag,
    new_tag: Option<Tag>,
    new_locality: Flag,
    history: Vec<TagSince>,
    encryption: EncryptionMode,
});

table!(StorageServerRejoinInfoRequest = 994279 => {
    id: Uid,
    datacenter: Option<Bytes>,
    reply: ReplyPromise<StorageServerRejoinInfoReply>,
});

requests! {
    UpdateCommitCostRequest -> Void,
    GetShardStateRequest -> GetShardStateReply,
    StorageQueuingMetricsRequest -> StorageQueuingMetricsReply,
    GetHotShardsRequest -> GetHotShardsReply,
    GetStorageCheckSumRequest -> GetStorageCheckSumReply,
    StorageServerRejoinInfoRequest -> StorageServerRejoinInfoReply,
}
