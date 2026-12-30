use bytes::Bytes;
use crustacean_core::{
    atomic::AtomicOp,
    error::ErrorCode,
    key::KeyRange,
    mutation::{Mutation, OffsetWidth, Operation, StampTemplate},
    tag::Tag,
    version::Version,
};

use crate::{
    address::{Host, RequestStream},
    domain::{Bounds, Flag},
    endpoints,
    greeting::ProtocolVersion,
    interface::{
        common::{RangeResult, SpanContext, TenantInfo, VersionVector, Void},
        storage::StorageServerInterface,
    },
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
};

table!(streamed GrvProxyInterface = 8743216 => {
    process_id: Option<Bytes>,
    provisional: Flag,
    get_read_version: RequestStream,
});

table!(streamed CommitProxyInterface = 8954922 => {
    process_id: Option<Bytes>,
    provisional: Flag,
    commit: RequestStream,
});

endpoints!(GrvProxyInterface.get_read_version => {
    wait_failure: 1,
    get_health_metrics: 2,
    refresh_global_config: 3,
});

endpoints!(CommitProxyInterface.commit => {
    get_read_version: 1,
    get_key_locations: 2,
    get_storage_rejoin_info: 3,
    wait_failure: 4,
    transaction_state: 5,
    get_health_metrics: 6,
    take_snapshot: 7,
    check_exclusion_safety: 8,
    get_shard_metrics: 9,
    expire_idempotency_id: 10,
    get_tenant_id: 11,
    get_blob_granule_locations: 12,
});

table!(TagCount => { tag: Bytes, count: u32 });

table!(GetReadVersionRequest = 838566 => {
    transaction_count: u32,
    flags: u32,
    tags: Vec<TagCount>,
    debug_id: Option<Uid>,
    reply: ReplyPromise<GetReadVersionReply>,
    span: SpanContext,
    max_version: Version,
});

table!(ThrottleLimits => { tps_rate: f64, expiration: f64 });

table!(TagThrottle => { tag: Bytes, limits: ThrottleLimits });

table!(GetReadVersionReply = 15709388 => {
    process_busy_time: i32,
    version: Version,
    locked: Flag,
    metadata_version: Option<Bytes>,
    tag_throttles: Vec<TagThrottle>,
    mid_shard_size: i64,
    default_throttled: Flag,
    batch_throttled: Flag,
    version_vector: VersionVector,
    proxy: Uid,
    tag_throttled_duration: f64,
});

table!(KeyLocationsRequest = 9144680 => {
    begin: Bytes,
    end: Option<Bytes>,
    limit: i32,
    reverse: Flag,
    reply: ReplyPromise<KeyLocationsReply>,
    span: SpanContext,
    tenant: TenantInfo,
    minimum_tenant_version: Version,
});

table!(Shard => { range: KeyRange, servers: Vec<StorageServerInterface> });

table!(TestingPair => { server: Uid, pair: StorageServerInterface });

table!(ServerTag => { server: Uid, tag: Tag });

table!(KeyLocationsReply = 10636023 => {
    shards: Vec<Shard>,
    testing_pairs: Vec<TestingPair>,
    server_tags: Vec<ServerTag>,
});

table!(streamed MutationRecord => { kind: u8, first: Bytes, second: Bytes });

impl MutationRecord {
    pub const SET: u8 = 0;
    pub const CLEAR_RANGE: u8 = 1;
    const STAMPED_KEY: u8 = 14;
    const STAMPED_VALUE: u8 = 15;

    pub fn set(key: Bytes, value: Bytes) -> Self {
        Self {
            kind: Self::SET,
            first: key,
            second: value,
        }
    }

    pub fn clear(range: &KeyRange) -> Self {
        let Bounds { begin, end } = Bounds::abbreviated(range.begin(), range.end());
        Self {
            kind: Self::CLEAR_RANGE,
            first: begin,
            second: end,
        }
    }

    pub fn cleared(&self) -> Option<KeyRange> {
        let is_clear = self.kind == Self::CLEAR_RANGE;
        let expanded = is_clear.then(|| self.expanded())?;
        KeyRange::new(expanded.first, expanded.second).ok()
    }

    pub fn expanded(&self) -> Self {
        match self.kind {
            Self::CLEAR_RANGE => {
                let Bounds { begin, end } = Bounds {
                    begin: self.first.clone(),
                    end: self.second.clone(),
                }
                .expanded();
                Self {
                    kind: self.kind,
                    first: begin,
                    second: end,
                }
            }
            _ => self.clone(),
        }
    }

    pub fn abbreviated(self) -> Self {
        match self.kind {
            Self::CLEAR_RANGE => {
                let Bounds { begin, end } = Bounds::abbreviated(&self.first, &self.second);
                Self {
                    kind: self.kind,
                    first: begin,
                    second: end,
                }
            }
            _ => self,
        }
    }

    pub fn stamped_key(key: Bytes, value: Bytes) -> Self {
        Self {
            kind: Self::STAMPED_KEY,
            first: key,
            second: value,
        }
    }

    pub fn stamped_value(key: Bytes, value: Bytes) -> Self {
        Self {
            kind: Self::STAMPED_VALUE,
            first: key,
            second: value,
        }
    }

    pub fn atomic(op: AtomicOp, key: Bytes, operand: Bytes) -> Option<Self> {
        let code = ATOMIC_CODES.iter().find(|code| code.op == op);
        code.map(|code| Self {
            kind: code.kind,
            first: key,
            second: operand,
        })
    }

    pub fn expanded_bytes(&self) -> usize {
        match (self.kind, self.second.is_empty(), self.first.len()) {
            (Self::CLEAR_RANGE, true, length @ 1..) => 2 * length - 1,
            (_, _, length) => length + self.second.len(),
        }
    }

    pub fn operation(self) -> Result<Operation, ErrorCode> {
        let Self {
            kind,
            first,
            second,
        } = self;
        match kind {
            Self::SET => Ok(Operation::Plain(Mutation::Set {
                key: first,
                value: second,
            })),
            Self::CLEAR_RANGE => {
                let Bounds { begin, end } = Bounds {
                    begin: first,
                    end: second,
                }
                .expanded();
                KeyRange::new(begin, end).map(|range| Operation::Plain(Mutation::ClearRange(range)))
            }
            Self::STAMPED_KEY => StampTemplate::parse(&first, OffsetWidth::FourBytes)
                .map(|key| Operation::StampedKey { key, value: second }),
            Self::STAMPED_VALUE => StampTemplate::parse(&second, OffsetWidth::FourBytes)
                .map(|value| Operation::StampedValue { key: first, value }),
            kind => ATOMIC_CODES
                .iter()
                .find(|code| code.kind == kind)
                .map(|code| {
                    Operation::Plain(Mutation::Atomic {
                        op: code.op,
                        key: first,
                        operand: second,
                    })
                })
                .ok_or(ErrorCode::CLIENT_INVALID_OPERATION),
        }
    }
}

struct AtomicCode {
    kind: u8,
    op: AtomicOp,
}

const ATOMIC_CODES: [AtomicCode; 12] = [
    AtomicCode {
        kind: 2,
        op: AtomicOp::Add,
    },
    AtomicCode {
        kind: 6,
        op: AtomicOp::LegacyAnd,
    },
    AtomicCode {
        kind: 7,
        op: AtomicOp::Or,
    },
    AtomicCode {
        kind: 8,
        op: AtomicOp::Xor,
    },
    AtomicCode {
        kind: 9,
        op: AtomicOp::AppendIfFits,
    },
    AtomicCode {
        kind: 12,
        op: AtomicOp::Max,
    },
    AtomicCode {
        kind: 13,
        op: AtomicOp::LegacyMin,
    },
    AtomicCode {
        kind: 16,
        op: AtomicOp::ByteMin,
    },
    AtomicCode {
        kind: 17,
        op: AtomicOp::ByteMax,
    },
    AtomicCode {
        kind: 18,
        op: AtomicOp::Min,
    },
    AtomicCode {
        kind: 19,
        op: AtomicOp::And,
    },
    AtomicCode {
        kind: 20,
        op: AtomicOp::CompareAndClear,
    },
];

table!(CommitTransaction => {
    read_conflicts: Vec<KeyRange>,
    write_conflicts: Vec<KeyRange>,
    mutations: Vec<MutationRecord>,
    read_snapshot: Version,
    report_conflicting_keys: Flag,
    lock_aware: Flag,
    span: Option<SpanContext>,
    tenants: Option<Vec<i64>>,
});

table!(ClearCost => { index: i32, cost: u64 });

table!(CommitCostEstimate => {
    operations: i32,
    write_costs: u64,
    clear_costs: Vec<ClearCost>,
    expensive_estimates: u32,
});

table!(CommitTransactionRequest = 93948 => {
    transaction: CommitTransaction,
    reply: ReplyPromise<CommitId>,
    flags: u32,
    debug_id: Option<Uid>,
    cost: Option<CommitCostEstimate>,
    tags: Option<Bytes>,
    span: SpanContext,
    tenant: TenantInfo,
    idempotency_id: Bytes,
});

table!(CommitId = 14254927 => {
    version: Version,
    batch: u16,
    metadata_version: Option<Bytes>,
    conflicting_ranges: Option<Vec<i32>>,
});

table!(ExpireIdempotencyId = 1900933 => {
    commit_version: Version,
    batch_high_byte: u8,
    tenant: TenantInfo,
});

table!(ExpiredIdempotencyIds = 3746945 => { expired: Version, expired_time: i64 });

table!(TenantIdReply = 11441284 => { id: i64 });

table!(TenantIdRequest = 11299717 => {
    reply: ReplyPromise<TenantIdReply>,
    name: Bytes,
    minimum_tenant_version: Version,
});

table!(HealthMetricsReply = 11544290 => { serialized: Bytes });

table!(HealthMetricsRequest = 11403900 => {
    reply: ReplyPromise<HealthMetricsReply>,
    detailed: Flag,
});

table!(ShardMetrics => { bytes: i64, begin: Bytes, bytes_per_ksecond: i64 });

table!(ShardMetricsReply = 7277713 => { shards: Vec<ShardMetrics> });

table!(ShardMetricsRequest = 14536812 => {
    range: KeyRange,
    limit: i32,
    reply: ReplyPromise<ShardMetricsReply>,
});

table!(Exclusion => { ip: Host, port: i32 });

table!(ExclusionSafetyReply = 11 => { safe: Flag });

table!(ExclusionSafetyRequest = 13852702 => {
    exclusions: Vec<Exclusion>,
    reply: ReplyPromise<ExclusionSafetyReply>,
});

table!(SnapshotRequest = 5427684 => {
    command: Bytes,
    id: Uid,
    reply: ReplyPromise<Void>,
    debug_id: Option<Uid>,
});

table!(GlobalConfigReply = 12680327 => { entries: RangeResult, version: Version });

table!(GlobalConfigRequest = 2828131 => {
    last_known: Version,
    reply: ReplyPromise<GlobalConfigReply>,
});

impl HealthMetricsReply {
    const NUMBERS: usize = 6 * 8;
    const FLAG_AND_COUNTS: usize = 1 + 4 + 4;

    pub fn idle() -> Self {
        Self {
            serialized: ProtocolVersion::PLAIN
                .0
                .to_le_bytes()
                .into_iter()
                .chain([0; Self::NUMBERS + Self::FLAG_AND_COUNTS])
                .collect(),
        }
    }
}

requests! {
    GetReadVersionRequest -> GetReadVersionReply as Everyone,
    KeyLocationsRequest -> KeyLocationsReply as Everyone where tenant,
    CommitTransactionRequest -> CommitId as Everyone where tenant,
    TenantIdRequest -> TenantIdReply as Everyone,
    HealthMetricsRequest -> HealthMetricsReply,
    ShardMetricsRequest -> ShardMetricsReply,
    ExclusionSafetyRequest -> ExclusionSafetyReply,
    SnapshotRequest -> Void,
    GlobalConfigRequest -> GlobalConfigReply as Everyone,
}
