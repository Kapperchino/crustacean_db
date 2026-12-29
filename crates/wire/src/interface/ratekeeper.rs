use bytes::Bytes;
use crustacean_core::version::Version;

use crate::{
    address::RequestStream,
    codes,
    domain::Flag,
    interface::{
        common::{LocalityData, Void},
        proxy::TagThrottle,
    },
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
};

table!(streamed RatekeeperInterface = 5983305 => {
    wait_failure: RequestStream,
    get_rate_info: RequestStream,
    halt: RequestStream,
    report_commit_costs: RequestStream,
    locality: LocalityData,
    id: Uid,
});

table!(streamed StorageHealth => {
    storage_queue: i64,
    durability_lag: i64,
    disk_usage: f64,
    cpu_usage: f64,
});

table!(streamed ServerHealth => { server: Uid, health: StorageHealth });

table!(streamed LogQueue => { log: Uid, bytes: i64 });

table!(streamed HealthMetrics => {
    worst_storage_queue: i64,
    worst_storage_durability_lag: i64,
    worst_log_queue: i64,
    tps_limit: f64,
    batch_limited: Flag,
    storage: Vec<ServerHealth>,
    log_queues: Vec<LogQueue>,
    limiting_storage_queue: i64,
    limiting_storage_durability_lag: i64,
});

codes!(TransactionPriority: u8 => {
    Batch = 0,
    Default = 1,
    Immediate = 2,
});

table!(PriorityThrottles => { priority: TransactionPriority, throttles: Vec<TagThrottle> });

table!(TagRate => { tag: Bytes, rate: f64 });

table!(RateInfoReply = 7845006 => {
    transaction_rate: f64,
    batch_transaction_rate: f64,
    lease_duration: f64,
    health: HealthMetrics,
    client_throttles: Option<Vec<PriorityThrottles>>,
    proxy_throttles: Option<Vec<TagRate>>,
});

table!(ThrottledTagCount => { tag: Bytes, count: u64 });

table!(RateInfoRequest = 9068521 => {
    requester: Uid,
    released_transactions: i64,
    released_batch_transactions: i64,
    version: Version,
    throttled_tags: Vec<ThrottledTagCount>,
    detailed: Flag,
    reply: ReplyPromise<RateInfoReply>,
});

table!(HaltRatekeeperRequest = 6997218 => { requester: Uid, reply: ReplyPromise<Void> });

table!(CommitCost => { operations: i32, cost: u64 });

table!(TagCommitCost => { tag: Bytes, cost: CommitCost });

table!(ServerCommitCosts => { server: Uid, tags: Vec<TagCommitCost> });

table!(ReportCommitCostsRequest = 8314904 => {
    costs: Vec<ServerCommitCosts>,
    reply: ReplyPromise<Void>,
});

requests! {
    RateInfoRequest -> RateInfoReply,
    HaltRatekeeperRequest -> Void,
    ReportCommitCostsRequest -> Void,
}
