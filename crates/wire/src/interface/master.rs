use bytes::Bytes;
use crustacean_core::{
    key::KeyRange,
    tag::{Locality, Tag},
    version::Version,
};

use crate::{
    address::RequestStream,
    domain::Flag,
    endpoints,
    interface::{
        common::{LocalityData, SpanContext, VersionVector, Void},
        proxy::CommitProxyInterface,
        resolver::ResolverInterface,
    },
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
};

table!(streamed MasterInterface = 5979145 => {
    locality: LocalityData,
    wait_failure: RequestStream,
});

endpoints!(MasterInterface.wait_failure => {
    get_commit_version: 1,
    get_live_committed_version: 2,
    report_live_committed_version: 3,
    update_recovery_data: 4,
});

table!(ChangeCoordinatorsRequest = 13605416 => {
    connection: Bytes,
    reply: ReplyPromise<Void>,
    master: Uid,
});

table!(ResolverMove = 11945475 => { range: KeyRange, destination: i32 });

table!(GetCommitVersionReply = 3568822 => {
    resolver_changes: Vec<ResolverMove>,
    resolver_changes_version: Version,
    version: Version,
    previous_version: Version,
    request_number: u64,
});

table!(GetCommitVersionRequest = 16683181 => {
    request_number: u64,
    most_recent_processed_request: u64,
    proxy: Uid,
    reply: ReplyPromise<GetCommitVersionReply>,
    span: SpanContext,
});

table!(PreviousCommitVersionReply = 16683183 => {});

table!(UpdateRecoveryDataRequest = 13605417 => {
    recovery_transaction_version: Version,
    last_epoch_end: Version,
    commit_proxies: Vec<CommitProxyInterface>,
    resolvers: Vec<ResolverInterface>,
    version_epoch: Option<i64>,
    reply: ReplyPromise<Void>,
    primary_locality: Locality,
});

table!(ReportCommittedVersionRequest = 1853148 => {
    version: Version,
    locked: Flag,
    metadata_version: Option<Bytes>,
    minimum_known_committed: Version,
    previous_version: Option<Version>,
    written_tags: Option<Vec<Tag>>,
    reply: ReplyPromise<Void>,
});

table!(LiveCommittedVersionReply = 1314732 => {
    debug_id: Option<Uid>,
    version: Version,
    locked: Flag,
    metadata_version: Option<Bytes>,
    minimum_known_committed: Version,
    version_vector: VersionVector,
});

table!(LiveCommittedVersionRequest = 12954034 => {
    debug_id: Option<Uid>,
    reply: ReplyPromise<LiveCommittedVersionReply>,
    span: SpanContext,
    max_version: Version,
});

table!(streamed LifetimeToken => { cluster_controller: Uid, count: i64 });

requests! {
    ChangeCoordinatorsRequest -> Void,
    GetCommitVersionRequest -> GetCommitVersionReply,
    UpdateRecoveryDataRequest -> Void,
    ReportCommittedVersionRequest -> Void,
    LiveCommittedVersionRequest -> LiveCommittedVersionReply,
}
