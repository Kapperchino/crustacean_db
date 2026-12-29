use std::{
    cell::{Cell, RefCell},
    ffi::CStr,
    rc::Rc,
};

use crustacean_commit_proxy::{batch::Measure, proxy::Meter};
use crustacean_core::version::Version;
use crustacean_runtime::{crew::Crew, event::Event, host::Host, notified::Notified};

use crate::{
    counters::{Counters, Ledger},
    histograms::{Histogram, Histograms},
    samples::{LatencyBands, LatencySample},
    voice::Voice,
};

const FASTEST_AT_FIRST: i64 = 1_000_000_000_000;
const NANOSECONDS: f64 = 1e9;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Count {
    Received,
    Versioned,
    Resolving,
    Resolved,
    Answered,
    Succeeded,
    Refused,
    Conflicts,
    QueuedTooLong,
    BatchesReceived,
    BatchesAnswered,
    MutationBytes,
    Mutations,
    ConflictRanges,
    LocationsAsked,
    LocationsAnswered,
    LocationsRefused,
    TenantsAsked,
    TenantsAnswered,
    TenantsRefused,
    GranulesAsked,
    GranulesAnswered,
    GranulesRefused,
    ExpensiveClears,
}

const NAMES: [&CStr; 24] = [
    c"TxnCommitIn",
    c"TxnCommitVersionAssigned",
    c"TxnCommitResolving",
    c"TxnCommitResolved",
    c"TxnCommitOut",
    c"TxnCommitOutSuccess",
    c"TxnCommitErrors",
    c"TxnConflicts",
    c"TxnRejectedForQueuedTooLong",
    c"CommitBatchIn",
    c"CommitBatchOut",
    c"MutationBytes",
    c"Mutations",
    c"ConflictRanges",
    c"KeyServerLocationIn",
    c"KeyServerLocationOut",
    c"KeyServerLocationErrors",
    c"TenantIdRequestIn",
    c"TenantIdRequestOut",
    c"TenantIdRequestErrors",
    c"BlobGranuleLocationIn",
    c"BlobGranuleLocationOut",
    c"BlobGranuleLocationErrors",
    c"ExpensiveClearCostEstCount",
];

impl From<Meter> for Count {
    fn from(meter: Meter) -> Self {
        match meter {
            Meter::TenantsAsked => Self::TenantsAsked,
            Meter::TenantsAnswered => Self::TenantsAnswered,
            Meter::TenantsRefused => Self::TenantsRefused,
            Meter::LocationsAsked => Self::LocationsAsked,
            Meter::LocationsAnswered => Self::LocationsAnswered,
            Meter::LocationsRefused => Self::LocationsRefused,
            Meter::GranulesAsked => Self::GranulesAsked,
            Meter::GranulesAnswered => Self::GranulesAnswered,
            Meter::GranulesRefused => Self::GranulesRefused,
            Meter::BatchesReceived => Self::BatchesReceived,
            Meter::TransactionsReceived => Self::Received,
            Meter::Mutations => Self::Mutations,
            Meter::MutationBytes => Self::MutationBytes,
            Meter::TransactionsRefused => Self::Refused,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Compute {
    slowest: i64,
    fastest: i64,
}

const UNMEASURED: Compute = Compute {
    slowest: 0,
    fastest: FASTEST_AT_FIRST,
};

struct Stopwatches {
    queueing: Rc<Histogram>,
    version: Rc<Histogram>,
    resolution: Rc<Histogram>,
    post_resolution: Rc<Histogram>,
    processing: Rc<Histogram>,
    logging: Rc<Histogram>,
    replies: Rc<Histogram>,
}

impl Stopwatches {
    fn new(histograms: &Histograms) -> Self {
        let times = |operation| histograms.times("CommitProxy", operation);
        Self {
            queueing: times("CommitBatchQueuing"),
            version: times("GetCommitVersion"),
            resolution: times("Resolution"),
            post_resolution: times("PostResolutionQueuing"),
            processing: times("ProcessingMutation"),
            logging: times("TlogLogging"),
            replies: times("ReplyCommit"),
        }
    }

    fn of(&self, measure: Measure) -> &Histogram {
        match measure {
            Measure::Queueing => &self.queueing,
            Measure::CommitVersion => &self.version,
            Measure::Resolution => &self.resolution,
            Measure::PostResolution => &self.post_resolution,
            Measure::Processing => &self.processing,
            Measure::Logging => &self.logging,
            Measure::Replies => &self.replies,
        }
    }
}

pub struct ProxyStats {
    voice: Voice,
    counters: Rc<Counters>,
    pub commits: Rc<LatencySample>,
    pub empty_parcels: Rc<LatencySample>,
    pub window: Rc<LatencySample>,
    queueing: Rc<LatencySample>,
    stopwatches: Stopwatches,
    pub bands: RefCell<Option<Rc<LatencyBands>>>,
    pub version: Notified<Version>,
    pub committed: Notified<Version>,
    pub last_assigned: Cell<Version>,
    pub held_bytes: Cell<i64>,
    pub tenants: Cell<usize>,
    compute: Cell<Compute>,
}

impl ProxyStats {
    pub fn new(voice: &Voice, histograms: &Histograms, committed: Version) -> Rc<Self> {
        let sample = |name| LatencySample::new(name, voice.id, voice.now());
        Rc::new(Self {
            counters: Rc::new(Counters::named(&NAMES)),
            commits: sample(c"CommitLatencyMetrics"),
            empty_parcels: sample(c"CommitBatchingEmptyMessageRatio"),
            window: sample(c"CommitBatchingWindowSize"),
            queueing: sample(c"ComputeLatency"),
            stopwatches: Stopwatches::new(histograms),
            bands: RefCell::default(),
            version: Notified::new(Version(0)),
            committed: Notified::new(committed),
            last_assigned: Cell::new(Version(0)),
            held_bytes: Cell::default(),
            tenants: Cell::default(),
            compute: Cell::new(UNMEASURED),
            voice: voice.clone(),
        })
    }

    pub fn add(&self, count: Count, amount: usize) {
        let now = self.voice.now();
        self.counters.add(now, count as usize, amount as i64);
    }

    pub fn total(&self, count: Count) -> i64 {
        self.counters.total(count as usize)
    }

    pub fn measure(&self, measure: Measure, seconds: f64) {
        self.stopwatches.of(measure).sample_seconds(seconds);
        match measure {
            Measure::Queueing => self.queueing.add(seconds),
            Measure::CommitVersion
            | Measure::Resolution
            | Measure::PostResolution
            | Measure::Processing
            | Measure::Logging
            | Measure::Replies => {}
        }
    }

    pub fn learn_compute(&self, seconds: f64) {
        let nanoseconds = (NANOSECONDS * seconds) as i64;
        let Compute { slowest, fastest } = self.compute.get();
        self.compute.set(Compute {
            slowest: slowest.max(nanoseconds),
            fastest: fastest.min(nanoseconds),
        });
    }

    pub fn log(self: &Rc<Self>, crew: &Crew) {
        let samples = [
            &self.commits,
            &self.empty_parcels,
            &self.window,
            &self.queueing,
        ];
        let host = &self.voice.host;
        samples
            .into_iter()
            .for_each(|sample| crew.add(sample.clone().log(host.clone())));
        let ledger = Ledger {
            kind: c"ProxyMetrics",
            topic: "ProxyMetrics".into(),
            id: self.voice.id,
        };
        let stats = self.clone();
        let further = move |event| stats.gauges(event);
        crew.add(self.counters.clone().log(host.clone(), ledger, further));
    }

    fn gauges(&self, event: Event) -> Event {
        let Compute { slowest, fastest } = self.compute.replace(UNMEASURED);
        event
            .detail(c"LastAssignedCommitVersion", self.last_assigned.get().0)
            .detail(c"Version", self.version.get().0)
            .detail(c"CommittedVersion", self.committed.get().0)
            .detail(c"CommitBatchesMemBytesCount", self.held_bytes.get())
            .detail(c"NumTenants", self.tenants.get())
            .detail(c"MaxCompute", slowest)
            .detail(c"MinCompute", fastest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_count_has_its_name() {
        assert_eq!(NAMES[Count::Received as usize], c"TxnCommitIn");
        assert_eq!(NAMES[Count::Mutations as usize], c"Mutations");
        assert_eq!(NAMES[Count::TenantsAsked as usize], c"TenantIdRequestIn");
        assert_eq!(
            NAMES.get(Count::ExpensiveClears as usize),
            NAMES.last(),
            "the last count has the last name"
        );
    }
}
