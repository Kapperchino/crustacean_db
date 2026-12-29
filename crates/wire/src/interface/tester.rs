use bytes::Bytes;
use crustacean_core::{key::KeyRange, protocol::Row};

use crate::{
    address::RequestStream, domain::Flag, identity::Wrapper, reply::ReplyPromise, requests, table,
    uid::Uid,
};

table!(CheckReply = 11 => { passed: Flag });

table!(PerformanceMetric = 5980618 => {
    name: String,
    format: String,
    value: f64,
    averaged: Flag,
});

table!(PerformanceMetrics = Wrapper::Vector.around(PerformanceMetric::IDENTIFIER) => {
    metrics: Vec<PerformanceMetric>,
});

table!(WorkloadInterface = 4454551 => {
    setup: RequestStream,
    start: RequestStream,
    check: RequestStream,
    metrics: RequestStream,
    stop: RequestStream,
});

table!(WorkloadRequest = 8121024 => {
    title: Bytes,
    timeout: i32,
    database_ping_delay: f64,
    shared_random_number: i64,
    use_database: Flag,
    options: Vec<Vec<Row>>,
    client: i32,
    client_count: i32,
    reply: ReplyPromise<WorkloadInterface>,
    default_tenant: Option<Bytes>,
    run_failure_workloads: Flag,
    disabled_failure_workloads: Vec<String>,
    ranges_to_check: Vec<KeyRange>,
});

table!(NetworkTestReply = 14465374 => { value: Bytes });

table!(NetworkTestRequest = 4146513 => {
    key: Bytes,
    reply_size: u32,
    reply: ReplyPromise<NetworkTestReply>,
});

table!(NetworkTestStreamingReply = 3726830 => {
    acknowledge: Option<Uid>,
    sequence: u16,
    index: i32,
});

table!(NetworkTestStreamingRequest = 2794452 => {
    reply: ReplyPromise<NetworkTestStreamingReply>,
});

requests! {
    WorkloadRequest -> WorkloadInterface,
    NetworkTestRequest -> NetworkTestReply,
}
