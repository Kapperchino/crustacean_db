use std::{ffi::CStr, rc::Rc};

use crustacean_runtime::host::Host;
use crustacean_wire::uid::Uid;

use crate::{counters::Counters, samples::LatencySample};

macro_rules! counts {
    ($($count:ident => $name:literal,)*) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[repr(usize)]
        pub enum Count {
            $($count,)*
        }

        impl Count {
            pub const NAMES: &[&CStr] = &[$($name,)*];
        }
    };
}

counts! {
    QueryQueue => c"QueryQueue",
    SystemKeyQueries => c"SystemKeyQueries",
    GetKeyQueries => c"GetKeyQueries",
    GetValueQueries => c"GetValueQueries",
    GetRangeQueries => c"GetRangeQueries",
    GetRangeSystemKeyQueries => c"GetRangeSystemKeyQueries",
    GetMappedRangeQueries => c"GetMappedRangeQueries",
    GetRangeStreamQueries => c"GetRangeStreamQueries",
    FinishedQueries => c"FinishedQueries",
    LowPriorityQueries => c"LowPriorityQueries",
    RowsQueried => c"RowsQueried",
    BytesQueried => c"BytesQueried",
    WatchQueries => c"WatchQueries",
    EmptyQueries => c"EmptyQueries",
    FeedRowsQueried => c"FeedRowsQueried",
    FeedBytesQueried => c"FeedBytesQueried",
    FeedStreamQueries => c"FeedStreamQueries",
    RejectedFeedStreamQueries => c"RejectedFeedStreamQueries",
    FeedVersionQueries => c"FeedVersionQueries",
    BytesInput => c"BytesInput",
    LogicalBytesInput => c"LogicalBytesInput",
    LogicalBytesMoveInOverhead => c"LogicalBytesMoveInOverhead",
    KvCommitLogicalBytes => c"KVCommitLogicalBytes",
    KvClearRanges => c"KVClearRanges",
    KvClearSingleKey => c"KVClearSingleKey",
    KvSystemClearRanges => c"KVSystemClearRanges",
    BytesDurable => c"BytesDurable",
    BytesFetched => c"BytesFetched",
    MutationBytes => c"MutationBytes",
    FeedBytesFetched => c"FeedBytesFetched",
    SampledBytesCleared => c"SampledBytesCleared",
    KvFetched => c"KVFetched",
    Mutations => c"Mutations",
    SetMutations => c"SetMutations",
    ClearRangeMutations => c"ClearRangeMutations",
    AtomicMutations => c"AtomicMutations",
    ChangeFeedMutations => c"ChangeFeedMutations",
    ChangeFeedMutationsDurable => c"ChangeFeedMutationsDurable",
    UpdateBatches => c"UpdateBatches",
    UpdateVersions => c"UpdateVersions",
    Loops => c"Loops",
    FetchWaitingMilliseconds => c"FetchWaitingMS",
    FetchWaitingCount => c"FetchWaitingCount",
    FetchExecutingMilliseconds => c"FetchExecutingMS",
    FetchExecutingCount => c"FetchExecutingCount",
    ReadsRejected => c"ReadsRejected",
    WrongShardServer => c"WrongShardServer",
    FetchedVersions => c"FetchedVersions",
    FetchesFromLogs => c"FetchesFromLogs",
    QuickGetValueHit => c"QuickGetValueHit",
    QuickGetValueMiss => c"QuickGetValueMiss",
    QuickGetKeyValuesHit => c"QuickGetKeyValuesHit",
    QuickGetKeyValuesMiss => c"QuickGetKeyValuesMiss",
    KvScanBytes => c"KVScanBytes",
    KvGetBytes => c"KVGetBytes",
    EagerReadsKeys => c"EagerReadsKeys",
    KvGets => c"KVGets",
    KvScans => c"KVScans",
    KvCommits => c"KVCommits",
    ChangeFeedDiskReads => c"ChangeFeedDiskReads",
    GetMappedRangeBytesQueried => c"GetMappedRangeBytesQueried",
    FinishedGetMappedRangeQueries => c"FinishedGetMappedRangeQueries",
    FinishedGetMappedRangeSecondaryQueries => c"FinishedGetMappedRangeSecondaryQueries",
    TreeSets => c"PTreeSets",
    TreeClears => c"PTreeClears",
    TreeClearSplits => c"PTreeClearSplits",
    ChangeServerKeysAssigned => c"ChangeServerKeysAssigned",
    ChangeServerKeysUnassigned => c"ChangeServerKeysUnassigned",
}

macro_rules! latencies {
    ($($latency:ident => $name:literal,)*) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[repr(usize)]
        pub enum Latency {
            $($latency,)*
        }

        impl Latency {
            pub const NAMES: &[&CStr] = &[$($name,)*];
        }
    };
}

latencies! {
    Read => c"ReadLatencyMetrics",
    Key => c"GetKeyMetrics",
    Value => c"GetValueMetrics",
    Range => c"GetRangeMetrics",
    VersionWait => c"ReadVersionWaitMetrics",
    QueueWait => c"ReadQueueWaitMetrics",
    MappedRange => c"GetMappedRangeMetrics",
    MappedRangeRemote => c"GetMappedRangeRemoteMetrics",
    MappedRangeLocal => c"GetMappedRangeLocalMetrics",
    StoredRange => c"KVGetRangeMetrics",
    Update => c"UpdateLatencyMetrics",
}

pub struct Ledger<H> {
    host: H,
    counters: Rc<Counters>,
    latencies: Vec<Rc<LatencySample>>,
}

impl<H: Host> Ledger<H> {
    pub fn new(host: H, id: Uid) -> Self {
        let now = host.now();
        let latencies = Latency::NAMES.iter();
        Self {
            counters: Rc::new(Counters::named(Count::NAMES)),
            latencies: latencies
                .map(|name| LatencySample::new(name, id, now))
                .collect(),
            host,
        }
    }

    pub fn add(&self, count: Count, amount: i64) {
        self.counters.add(self.host.now(), count as usize, amount);
    }

    pub fn count(&self, count: Count) {
        self.add(count, 1);
    }

    pub fn total(&self, count: Count) -> i64 {
        self.counters.total(count as usize)
    }

    pub fn rate(&self, count: Count) -> f64 {
        self.counters.rate(self.host.now(), count as usize)
    }

    pub fn took(&self, latency: Latency, seconds: f64) {
        self.latencies[latency as usize].add(seconds);
    }

    pub fn counters(&self) -> &Rc<Counters> {
        &self.counters
    }

    pub fn latencies(&self) -> &[Rc<LatencySample>] {
        &self.latencies
    }
}
