use anyhow::{Context, Result};
use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    protocol::{Continuation, Row},
    selector::{Anchor, KeySelector},
    version::Version,
};

use crate::{
    address::RequestStream,
    builder::Slots,
    domain::Flag,
    endpoints,
    interface::common::{
        LocalityData, RangeResult, ReadOptions, Rows, SpanContext, TenantInfo, VersionVector,
    },
    layout::Shape,
    message::Fields,
    reply::{Balanced, ReplyPromise, Streamed},
    requests, table,
    uid::Uid,
    value::{Member, Value, choose, chosen},
};

table!(StorageServerInterface = 15302073 => {
    id: Uid,
    locality: LocalityData,
    get_value: RequestStream,
    testing_pair: Option<Uid>,
    accepting_requests: Flag,
});

endpoints!(StorageServerInterface.get_value => {
    get_key: 1,
    get_key_values: 2,
    get_shard_state: 3,
    wait_metrics: 4,
    split_metrics: 5,
    get_storage_metrics: 6,
    wait_failure: 7,
    get_queuing_metrics: 8,
    get_store_type: 9,
    watch_value: 10,
    get_read_hot_ranges: 11,
    get_range_split_points: 12,
    get_key_values_stream: 13,
    get_mapped_key_values: 14,
    change_feed_stream: 15,
    overlapping_change_feeds: 16,
    change_feed_pop: 17,
    change_feed_version_update: 18,
    checkpoint: 19,
    fetch_checkpoint: 20,
    fetch_checkpoint_key_values: 21,
    update_commit_cost: 22,
    audit_storage: 23,
    get_hot_shards: 24,
    get_check_sum: 25,
});

table!(GetValueRequest = 8454530 => {
    key: Bytes,
    version: Version,
    tags: Option<Bytes>,
    reply: ReplyPromise<GetValueReply>,
    span: SpanContext,
    tenant: TenantInfo,
    options: Option<ReadOptions>,
    commit_versions: VersionVector,
});

table!(GetValueReply = 1378929 => {
    penalty: f64,
    error: Option<ErrorCode>,
    value: Option<Bytes>,
    cached: Flag,
});

table!(GetKeyRequest = 10457870 => {
    selector: KeySelector,
    version: Version,
    tags: Option<Bytes>,
    reply: ReplyPromise<GetKeyReply>,
    span: SpanContext,
    tenant: TenantInfo,
    options: Option<ReadOptions>,
    commit_versions: VersionVector,
});

table!(GetKeyReply = 11226513 => {
    penalty: f64,
    error: Option<ErrorCode>,
    selector: KeySelector,
    cached: Flag,
});

table!(GetKeyValuesRequest = 6795746 => {
    begin: KeySelector,
    end: KeySelector,
    version: Version,
    limit: i32,
    byte_limit: i32,
    tags: Option<Bytes>,
    reply: ReplyPromise<GetKeyValuesReply>,
    span: SpanContext,
    tenant: TenantInfo,
    options: Option<ReadOptions>,
    commit_versions: VersionVector,
});

table!(GetKeyValuesReply = 1783066 => {
    penalty: f64,
    error: Option<ErrorCode>,
    rows: Rows,
    version: Version,
    more: Continuation,
    cached: Flag,
});

table!(KeyValuesStreamRequest = 6795746 => {
    begin: KeySelector,
    end: KeySelector,
    version: Version,
    limit: i32,
    byte_limit: i32,
    tags: Option<Bytes>,
    reply: ReplyPromise<KeyValuesStreamReply>,
    span: SpanContext,
    tenant: TenantInfo,
    options: Option<ReadOptions>,
    commit_versions: VersionVector,
});

table!(KeyValuesStreamReply = 1783066 => {
    acknowledge: Option<Uid>,
    sequence: u16,
    rows: Rows,
    version: Version,
    more: Continuation,
    cached: Flag,
});

const STREAM_REPLY_BYTES: usize = 80;
const STREAM_ROW_BYTES: usize = 24;

impl Streamed for KeyValuesStreamReply {
    fn acknowledgements(&self) -> Option<Uid> {
        self.acknowledge
    }

    fn sequence(&self) -> u16 {
        self.sequence
    }

    fn expected_bytes(&self) -> i64 {
        let Rows(rows) = &self.rows;
        let rows = rows.iter();
        let rows = rows.map(|row| STREAM_ROW_BYTES + row.key.len() + row.value.len());
        (STREAM_REPLY_BYTES + rows.sum::<usize>()) as i64
    }
}

table!(GetMappedKeyValuesRequest = 6795747 => {
    begin: KeySelector,
    end: KeySelector,
    mapper: Bytes,
    version: Version,
    limit: i32,
    byte_limit: i32,
    tags: Option<Bytes>,
    reply: ReplyPromise<GetMappedKeyValuesReply>,
    span: SpanContext,
    tenant: TenantInfo,
    options: Option<ReadOptions>,
    commit_versions: VersionVector,
});

table!(MappedValue => { key: Bytes, result: Option<Bytes> });

table!(MappedRange => { begin: KeySelector, end: KeySelector, result: RangeResult });

#[derive(Clone, Debug, PartialEq)]
pub enum Mapped {
    Value(MappedValue),
    Range(MappedRange),
}

impl Member for Mapped {
    const SHAPES: &'static [Shape] = Shape::UNION;

    fn save(&self, slots: &mut Slots<'_>) {
        match self {
            Self::Value(value) => choose(slots, 0, value),
            Self::Range(range) => choose(slots, 1, range),
        }
    }

    fn load(fields: &mut Fields<'_>) -> Result<Self> {
        let choice = chosen(fields)?;
        match choice.alternative.context("a mapped row holds nothing")? {
            0 => MappedValue::fetch(fields.message(), choice.at).map(Self::Value),
            _ => MappedRange::fetch(fields.message(), choice.at).map(Self::Range),
        }
    }
}

table!(MappedRow => { row: Row, mapped: Mapped });

table!(GetMappedKeyValuesReply = 1783067 => {
    penalty: f64,
    error: Option<ErrorCode>,
    rows: Vec<MappedRow>,
    version: Version,
    more: Continuation,
    cached: Flag,
});

table!(WatchValueRequest = 14747733 => {
    key: Bytes,
    value: Option<Bytes>,
    version: Version,
    tags: Option<Bytes>,
    debug_id: Option<Uid>,
    reply: ReplyPromise<WatchValueReply>,
    span: SpanContext,
    tenant: TenantInfo,
});

table!(WatchValueReply = 3 => { version: Version, cached: Flag });

table!(StorageMetrics = 13622226 => {
    bytes: i64,
    bytes_written_per_ksecond: i64,
    ios_per_ksecond: i64,
    bytes_read_per_ksecond: i64,
    operations_read_per_ksecond: i64,
});

table!(WaitMetricsRequest = 1795961 => {
    range: KeyRange,
    minimum: StorageMetrics,
    maximum: StorageMetrics,
    reply: ReplyPromise<StorageMetrics>,
    tenant: TenantInfo,
    minimum_version: Version,
});

table!(SplitMetricsReply = 11530792 => {
    splits: Vec<Bytes>,
    used: StorageMetrics,
    more: Continuation,
});

table!(SplitMetricsRequest = 10463876 => {
    range: KeyRange,
    limits: StorageMetrics,
    used: StorageMetrics,
    estimated: StorageMetrics,
    is_last_shard: Flag,
    reply: ReplyPromise<SplitMetricsReply>,
    minimum_split_bytes: Option<i32>,
});

table!(SplitRangeReply = 11813134 => { split_points: Vec<Bytes> });

table!(SplitRangeRequest = 10725174 => {
    range: KeyRange,
    chunk_size: i64,
    reply: ReplyPromise<SplitRangeReply>,
    tenant: TenantInfo,
});

table!(ReadHotRange => {
    range: KeyRange,
    density: f64,
    read_bandwidth: f64,
    bytes: i64,
    read_operations: f64,
});

table!(ReadHotRangesReply = 10424537 => { ranges: Vec<ReadHotRange> });

table!(ReadHotRangesRequest = 10259266 => {
    range: KeyRange,
    reply: ReplyPromise<ReadHotRangesReply>,
    kind: u8,
    chunk_count: i32,
});

table!(StorageMetricsReply = 15491478 => {
    load: StorageMetrics,
    available: StorageMetrics,
    capacity: StorageMetrics,
    bytes_input_rate: f64,
    version_lag: i64,
    last_update: f64,
    bytes_durable: i64,
    bytes_input: i64,
});

table!(StorageMetricsRequest = 13290999 => { reply: ReplyPromise<StorageMetricsReply> });

requests! {
    GetValueRequest -> GetValueReply as Everyone where tenant,
    GetKeyRequest -> GetKeyReply as Everyone where tenant,
    GetKeyValuesRequest -> GetKeyValuesReply as Everyone where tenant,
    KeyValuesStreamRequest -> KeyValuesStreamReply as Everyone where tenant,
    GetMappedKeyValuesRequest -> GetMappedKeyValuesReply as Everyone where tenant,
    WatchValueRequest -> WatchValueReply as Everyone where tenant,
    WaitMetricsRequest -> StorageMetrics as Everyone where tenant,
    SplitMetricsRequest -> SplitMetricsReply,
    SplitRangeRequest -> SplitRangeReply where tenant,
    ReadHotRangesRequest -> ReadHotRangesReply,
    StorageMetricsRequest -> StorageMetricsReply,
}

const PENALTY: f64 = 1.0;

impl Balanced for GetValueReply {
    fn failed(error: ErrorCode) -> Self {
        Self {
            error: Some(error),
            ..Self::found(None)
        }
    }
}

impl GetValueReply {
    pub fn found(value: Option<Bytes>) -> Self {
        Self {
            penalty: PENALTY,
            error: None,
            value,
            cached: Flag::Off,
        }
    }
}

impl Balanced for GetKeyReply {
    fn failed(error: ErrorCode) -> Self {
        Self {
            error: Some(error),
            ..Self::found(KeySelector {
                key: Bytes::new(),
                anchor: Anchor::BeforeKey,
                offset: 0,
            })
        }
    }
}

impl GetKeyReply {
    pub fn found(selector: KeySelector) -> Self {
        Self {
            penalty: PENALTY,
            error: None,
            selector,
            cached: Flag::Off,
        }
    }
}

impl Balanced for GetKeyValuesReply {
    fn failed(error: ErrorCode) -> Self {
        Self {
            penalty: PENALTY,
            error: Some(error),
            rows: Rows(Vec::new()),
            version: Version::NONE,
            more: Continuation::Exhausted,
            cached: Flag::Off,
        }
    }
}

impl Balanced for GetMappedKeyValuesReply {
    fn failed(error: ErrorCode) -> Self {
        Self {
            penalty: PENALTY,
            error: Some(error),
            rows: Vec::new(),
            version: Version::NONE,
            more: Continuation::Exhausted,
            cached: Flag::Off,
        }
    }
}
