use std::{
    cell::{Cell, RefCell},
    ffi::CStr,
    rc::Rc,
};

use crustacean_core::version::Version;
use crustacean_granules::worker::world::{Budget, Counter, Gauge, Knobs, Latency};
use crustacean_runtime::{event::Event, fault::Fault, host::Host};
use futures::future::try_join_all;

use crate::{
    allowance::Allowance,
    counters::{Counters, Ledger},
    samples::LatencySample,
    voice::Voice,
};

const COUNTED: [&CStr; 29] = [
    c"S3PutReqs",
    c"S3GetReqs",
    c"S3DeleteReqs",
    c"DeltaFilesWritten",
    c"SnapshotFilesWritten",
    c"DeltaBytesWritten",
    c"SnapshotBytesWritten",
    c"BytesReadFromS3ForCompaction",
    c"RangeAssignmentRequests",
    c"ReadRequests",
    c"SummaryReads",
    c"WrongShardServer",
    c"ChangeFeedInputBytes",
    c"ReadReqTotalFilesReturned",
    c"ReadReqDeltaBytesReturned",
    c"CommitVersionChecks",
    c"GranuleUpdateErrors",
    c"GranuleRequestTimeouts",
    c"ReadRequestsWithBegin",
    c"ReadRequestsCollapsed",
    c"FlushGranuleReqs",
    c"CompressionBytesRaw",
    c"CompressionBytesFinal",
    c"FullRejections",
    c"ForceFlushCleanups",
    c"ReadDrivenCompactions",
    c"OldFeedSnapshots",
    c"BlockInFlightSnapshots",
    c"BytesReadFromFDBForInitialSnapshot",
];

#[derive(Clone, Copy, Debug, Default)]
struct Memory {
    resident: i64,
    estimated: i64,
}

#[derive(Clone, Copy, Debug)]
struct FeedLevel {
    minimum: Version,
    lag: i64,
    late: usize,
}

pub struct Records {
    voice: Voice,
    counters: Rc<Counters>,
    gauges: RefCell<[i64; 4]>,
    samples: [Rc<LatencySample>; 5],
    budgets: [Rc<Allowance>; 3],
    memory: Cell<Memory>,
    feeds: Cell<FeedLevel>,
}

impl Records {
    pub fn open(voice: Voice, initial_snapshots: i64, knobs: &Knobs) -> Rc<Self> {
        let now = voice.now();
        let sample = |name| LatencySample::new(name, voice.id, now);
        Rc::new(Self {
            counters: Rc::new(Counters::named(&COUNTED)),
            gauges: RefCell::default(),
            samples: [
                sample(c"SnapshotBlobWriteMetrics"),
                sample(c"DeltaBlobWriteMetrics"),
                sample(c"GranuleResnapshotMetrics"),
                sample(c"GranuleReadLatencyMetrics"),
                sample(c"DeltaUpdateMetrics"),
            ],
            budgets: [
                Allowance::of(initial_snapshots),
                Allowance::of(knobs.resnapshot_budget),
                Allowance::of(knobs.delta_budget),
            ],
            memory: Cell::default(),
            feeds: Cell::new(FeedLevel {
                minimum: Version(0),
                lag: 0,
                late: 0,
            }),
            voice,
        })
    }

    pub fn count(&self, counter: Counter, amount: i64) {
        self.counters
            .add(self.voice.now(), counter as usize, amount);
    }

    pub fn shift(&self, gauge: Gauge, amount: i64) {
        self.gauges.borrow_mut()[gauge as usize] += amount;
    }

    pub fn gauge(&self, gauge: Gauge) -> i64 {
        self.gauges.borrow()[gauge as usize]
    }

    pub fn measure(&self, latency: Latency, seconds: f64) {
        self.samples[latency as usize].add(seconds);
    }

    pub fn budget(&self, budget: Budget) -> &Rc<Allowance> {
        &self.budgets[budget as usize]
    }

    pub fn note_resident(&self, resident: i64) {
        let memory = self.memory.get();
        self.memory.set(Memory { resident, ..memory });
    }

    pub fn note_estimated(&self, estimated: i64) {
        let memory = self.memory.get();
        self.memory.set(Memory {
            estimated,
            ..memory
        });
    }

    pub fn note_feeds(&self, latest: Version, minimum: Version, late: usize) {
        self.feeds.set(FeedLevel {
            minimum,
            lag: latest.0.saturating_sub(minimum.0).max(0),
            late,
        });
    }

    fn further(&self, event: Event) -> Event {
        let [ranges, buffered, reads, checks] = *self.gauges.borrow();
        let (feeds, memory) = (self.feeds.get(), self.memory.get());
        let [snapshots, resnapshots, deltas] = &self.budgets;
        event
            .detail(c"NumRangesAssigned", ranges)
            .detail(c"MutationBytesBuffered", buffered)
            .detail(c"ActiveReadRequests", reads)
            .detail(c"GranulesPendingSplitCheck", checks)
            .detail(c"MinimumChangeFeedVersion", feeds.minimum.0)
            .detail(c"CFVersionLag", feeds.lag)
            .detail(c"NotAtLatestChangeFeeds", feeds.late as i64)
            .detail(c"LastResidentMemory", memory.resident)
            .detail(c"EstimatedMaxResidentMemory", memory.estimated)
            .detail(c"InitialSnapshotsActive", snapshots.active())
            .detail(c"InitialSnapshotsWaiting", snapshots.waiting() as i64)
            .detail(c"ReSnapshotBytesActive", resnapshots.active())
            .detail(c"ReSnapshotBytesWaiting", resnapshots.waiting() as i64)
            .detail(c"DeltaFileWriteBytesActive", deltas.active())
            .detail(c"DeltaFileWriteBytesWaiting", deltas.waiting() as i64)
    }

    pub async fn report(self: Rc<Self>) -> Result<(), Fault> {
        let ledger = Ledger {
            kind: c"BlobWorkerMetrics",
            topic: "BlobWorkerMetrics".into(),
            id: self.voice.id,
        };
        let records = self.clone();
        let counted = self.counters.clone();
        let counted = counted.log(self.voice.clone(), ledger, move |event| {
            records.further(event)
        });
        let samples = self.samples.iter().cloned();
        let sampled = samples.map(|sample| sample.log(self.voice.clone()));
        futures::try_join!(counted, try_join_all(sampled)).map(drop)
    }
}
