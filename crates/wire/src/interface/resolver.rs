use bytes::Bytes;
use crustacean_core::{key::KeyRange, protocol::Row, tag::Tag, version::Version};

use crate::{
    address::{Endpoint, RequestStream},
    domain::Flag,
    interface::{
        common::{LocalityData, SpanContext, Void},
        proxy::{CommitTransaction, MutationRecord},
    },
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
};

table!(streamed ResolverInterface = 1755944 => {
    id: Uid,
    locality: LocalityData,
    resolve: RequestStream,
    metrics: RequestStream,
    split: RequestStream,
    wait_failure: RequestStream,
    transaction_state: RequestStream,
});

table!(StateTransaction = 6150271 => {
    committed: Flag,
    mutations: Vec<MutationRecord>,
    tenants: Option<Vec<i64>>,
});

table!(ConflictingRanges => { transaction: i32, ranges: Vec<i32> });

table!(PreviousLogCommit => { log: u16, version: Version });

table!(ResolveBatchReply = 15472264 => {
    committed: Vec<u8>,
    state_mutations: Vec<Vec<StateTransaction>>,
    debug_id: Option<Uid>,
    conflicting_ranges: Vec<ConflictingRanges>,
    private_mutations: Vec<Bytes>,
    private_mutation_count: u32,
    previous_log_commits: Vec<PreviousLogCommit>,
    written_tags: Vec<Tag>,
});

table!(ResolveBatchRequest = 16462858 => {
    previous_version: Version,
    version: Version,
    last_received_version: Version,
    transactions: Vec<CommitTransaction>,
    state_transactions: Vec<i32>,
    reply: ReplyPromise<ResolveBatchReply>,
    debug_id: Option<Uid>,
    written_tags: Vec<Tag>,
    span: SpanContext,
});

table!(ResolutionMetricsReply = 3 => { value: i64 });

table!(ResolutionMetricsRequest = 11663527 => { reply: ReplyPromise<ResolutionMetricsReply> });

table!(ResolutionSplitReply = 12137765 => { key: Bytes, used: i64 });

table!(ResolutionSplitRequest = 167535 => {
    range: KeyRange,
    offset: i64,
    front: Flag,
    reply: ReplyPromise<ResolutionSplitReply>,
});

table!(TransactionStateRequest = 15250781 => {
    rows: Vec<Row>,
    sequence: u64,
    last: Flag,
    broadcast: Vec<Endpoint>,
    reply: ReplyPromise<Void>,
});

requests! {
    ResolveBatchRequest -> ResolveBatchReply,
    ResolutionMetricsRequest -> ResolutionMetricsReply,
    ResolutionSplitRequest -> ResolutionSplitReply,
    TransactionStateRequest -> Void,
}
