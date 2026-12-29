use bytes::Bytes;
use crustacean_core::key::KeyRange;

use crate::{
    address::RequestStream,
    codes,
    domain::Flag,
    interface::{
        cluster::SplitShardReply,
        common::{LocalityData, Void},
        proxy::{Exclusion, ShardMetrics},
    },
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
};

table!(streamed DataDistributorInterface = 12383874 => {
    wait_failure: RequestStream,
    halt: RequestStream,
    locality: LocalityData,
    id: Uid,
    snapshot: RequestStream,
    check_exclusion_safety: RequestStream,
    get_metrics: RequestStream,
    split_range: RequestStream,
    get_wiggler_state: RequestStream,
    trigger_audit: RequestStream,
    get_tenants_over_quota: RequestStream,
});

table!(HaltDataDistributorRequest = 1904127 => { requester: Uid, reply: ReplyPromise<Void> });

table!(DistributorMetricsReply = 1284337 => {
    shards: Vec<ShardMetrics>,
    middle_shard_size: Option<i64>,
});

table!(DistributorMetricsRequest = 1059267 => {
    range: KeyRange,
    limit: i32,
    reply: ReplyPromise<DistributorMetricsReply>,
    only_middle: Flag,
});

table!(DistributorSnapshotRequest = 5427684 => {
    command: Bytes,
    id: Uid,
    reply: ReplyPromise<Void>,
    debug_id: Option<Uid>,
});

table!(DistributorExclusionSafetyReply = 13005960 => { safe: Flag });

table!(DistributorExclusionSafetyRequest = 5830931 => {
    exclusions: Vec<Exclusion>,
    reply: ReplyPromise<DistributorExclusionSafetyReply>,
});

table!(DistributorSplitRangeRequest = 1384441 => {
    split_points: Vec<Bytes>,
    reply: ReplyPromise<SplitShardReply>,
});

codes!(WigglerState: u8 => {
    Invalid = 0,
    Running = 1,
    Paused = 2,
});

table!(StorageWigglerStateReply = 356721 => { primary: WigglerState, remote: WigglerState });

table!(StorageWigglerStateRequest = 356722 => { reply: ReplyPromise<StorageWigglerStateReply> });

table!(TenantsOverQuotaReply = 5952266 => { tenants: Vec<i64> });

table!(TenantsOverQuotaRequest = 84290 => { reply: ReplyPromise<TenantsOverQuotaReply> });

requests! {
    HaltDataDistributorRequest -> Void,
    DistributorMetricsRequest -> DistributorMetricsReply,
    DistributorSnapshotRequest -> Void,
    DistributorExclusionSafetyRequest -> DistributorExclusionSafetyReply,
    DistributorSplitRangeRequest -> SplitShardReply,
    StorageWigglerStateRequest -> StorageWigglerStateReply,
    TenantsOverQuotaRequest -> TenantsOverQuotaReply,
}
