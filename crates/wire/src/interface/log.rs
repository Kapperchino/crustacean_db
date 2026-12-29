use bytes::Bytes;
use crustacean_core::{tag::Tag, version::Version};

use crate::{
    address::RequestStream,
    domain::Flag,
    endpoints, inline,
    interface::common::{LocalityData, SpanContext, Void},
    layout::Shape,
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
};

table!(streamed TLogInterface = 16308510 => {
    id: Uid,
    shared_log: Uid,
    locality: LocalityData,
    peek: RequestStream,
});

endpoints!(TLogInterface.peek => {
    pop: 1,
    commit: 2,
    lock: 3,
    get_queuing_metrics: 4,
    confirm_running: 5,
    wait_failure: 6,
    recovery_finished: 7,
    disable_pop: 8,
    enable_pop: 9,
    snapshot: 10,
    peek_stream: 11,
    track_recovery: 12,
    set_cluster_recovery_version: 13,
});

table!(TLogRecoveryFinishedRequest = 8818668 => { reply: ReplyPromise<Void> });

table!(UnknownCommittedVersions = 11822137 => {
    version: Version,
    previous: Version,
    logs: Vec<u16>,
});

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetiredUnknownVersion {
    pub version: Version,
    pub count: i32,
}

inline!(
    RetiredUnknownVersion,
    Shape { size: 16, align: 8 },
    |entry: RetiredUnknownVersion| {
        let [version, count] = [entry.version.0, i64::from(entry.count as u32)];
        (i128::from(count) << 64 | i128::from(version as u64)).to_le_bytes()
    },
    |bytes| {
        let packed = i128::from_le_bytes(bytes);
        Ok(RetiredUnknownVersion {
            version: Version(packed as i64),
            count: (packed >> 64) as i32,
        })
    }
);

table!(TLogLockResult = 11822027 => {
    end: Version,
    known_committed: Version,
    retired_unknown_versions: Vec<RetiredUnknownVersion>,
    id: Uid,
    unknown_committed: Vec<UnknownCommittedVersions>,
    log: Uid,
});

table!(TLogConfirmRunningRequest = 10929130 => {
    debug_id: Option<Uid>,
    reply: ReplyPromise<Void>,
});

table!(TLogPeekReply = 11365689 => {
    messages: Bytes,
    end: Version,
    popped: Option<Version>,
    max_known: Version,
    minimum_known_committed: Version,
    begin: Option<Version>,
    only_spilled: Flag,
});

table!(PeekSequence => { peeker: Uid, number: i32 });

table!(TLogPeekRequest = 11001131 => {
    begin: Version,
    tag: Tag,
    return_if_blocked: Flag,
    only_spilled: Flag,
    sequence: Option<PeekSequence>,
    reply: ReplyPromise<TLogPeekReply>,
});

table!(TLogPeekStreamReply = 10072848 => {
    acknowledge: Option<Uid>,
    sequence: u16,
    peeked: TLogPeekReply,
});

table!(TLogPeekStreamRequest = 10072821 => {
    begin: Version,
    tag: Tag,
    return_if_blocked: Flag,
    byte_limit: i32,
    reply: ReplyPromise<TLogPeekStreamReply>,
});

table!(TLogPopRequest = 5556423 => {
    to: Version,
    durable_known_committed: Version,
    tag: Tag,
    reply: ReplyPromise<Void>,
});

table!(TLogCommitReply = 3 => { version: Version });

table!(TLogCommitRequest = 4022206 => {
    previous_version: Version,
    version: Version,
    known_committed: Version,
    minimum_known_committed: Version,
    messages: Bytes,
    reply: ReplyPromise<TLogCommitReply>,
    debug_id: Option<Uid>,
    log_count: u16,
    span: SpanContext,
    sequencer_previous_version: Version,
    logs: Vec<u16>,
});

table!(StorageBytes = 3928581 => { free: i64, total: i64, used: i64, available: i64 });

table!(TLogQueuingMetricsReply = 12206626 => {
    local_time: f64,
    instance: i64,
    bytes_durable: i64,
    bytes_input: i64,
    storage: StorageBytes,
    version: Version,
});

table!(TLogQueuingMetricsRequest = 7798476 => { reply: ReplyPromise<TLogQueuingMetricsReply> });

table!(TLogDisablePopRequest = 4022806 => {
    snapshot: Uid,
    reply: ReplyPromise<Void>,
    debug_id: Option<Uid>,
});

table!(TLogEnablePopRequest = 4022809 => {
    snapshot: Uid,
    reply: ReplyPromise<Void>,
    debug_id: Option<Uid>,
});

table!(TLogSnapshotRequest = 8184128 => {
    reply: ReplyPromise<Void>,
    command: Bytes,
    snapshot: Uid,
    role: Bytes,
});

table!(TrackTLogRecoveryReply = 5736775 => { oldest_unrecovered_start: Version });

table!(TrackTLogRecoveryRequest = 6876454 => {
    oldest_generation_recover_at: Version,
    reply: ReplyPromise<TrackTLogRecoveryReply>,
});

table!(SetClusterRecoveryVersionRequest = 6876464 => {
    recovery_version: Version,
    reply: ReplyPromise<Void>,
});

requests! {
    TLogRecoveryFinishedRequest -> Void,
    TLogConfirmRunningRequest -> Void,
    TLogPeekRequest -> TLogPeekReply,
    TLogPeekStreamRequest -> TLogPeekStreamReply,
    TLogPopRequest -> Void,
    TLogCommitRequest -> TLogCommitReply,
    TLogQueuingMetricsRequest -> TLogQueuingMetricsReply,
    TLogDisablePopRequest -> Void,
    TLogEnablePopRequest -> Void,
    TLogSnapshotRequest -> Void,
    TrackTLogRecoveryRequest -> TrackTLogRecoveryReply,
    SetClusterRecoveryVersionRequest -> Void,
}
