use std::{cell::RefCell, ffi::CStr, rc::Rc};

use crustacean_granules::manager::world::{Counter, Gauge};
use crustacean_runtime::{event::Event, fault::Fault, host::Host};

use crate::{
    counters::{Counters, Ledger},
    voice::Voice,
};

const COUNTED: [&CStr; 13] = [
    c"GranuleSplits",
    c"GranuleWriteHotSplits",
    c"GranuleMerges",
    c"CCGranulesChecked",
    c"CCRowsChecked",
    c"CCBytesChecked",
    c"CCMismatches",
    c"CCTimeouts",
    c"CCErrors",
    c"PurgesProcessed",
    c"GranulesFullyPurged",
    c"GranulesPartiallyPurged",
    c"FilesPurged",
];
const GAUGED: [&CStr; 9] = [
    c"ActiveMerges",
    c"HardBoundaries",
    c"SoftBoundaries",
    c"BlockedAssignments",
    c"LastFlushVersion",
    c"LastMLogTruncationVersion",
    c"LastManifestSeqNo",
    c"LastManifestDumpTs",
    c"ManifestSizeInBytes",
];

pub struct Records {
    voice: Voice,
    epoch: i64,
    counters: Rc<Counters>,
    gauges: RefCell<[i64; 10]>,
}

impl Records {
    pub fn open(voice: Voice, epoch: i64) -> Rc<Self> {
        Rc::new(Self {
            counters: Rc::new(Counters::named(&COUNTED)),
            gauges: RefCell::default(),
            voice,
            epoch,
        })
    }

    pub fn count(&self, counter: Counter, amount: i64) {
        self.counters
            .add(self.voice.now(), counter as usize, amount);
    }

    pub fn gauge(&self, gauge: Gauge, amount: i64) {
        self.gauges.borrow_mut()[gauge as usize] = amount;
    }

    fn further(&self, event: Event) -> Event {
        let [workers, others @ ..] = *self.gauges.borrow();
        let counted = event
            .detail(c"WorkerCount", workers)
            .detail(c"Epoch", self.epoch);
        let gauges = GAUGED.into_iter().zip(others);
        gauges.fold(counted, |event, (name, amount)| event.detail(name, amount))
    }

    pub async fn report(self: Rc<Self>) -> Result<(), Fault> {
        let ledger = Ledger {
            kind: c"BlobManagerMetrics",
            topic: "BlobManagerMetrics".into(),
            id: self.voice.id,
        };
        let (records, counted) = (self.clone(), self.counters.clone());
        let voice = self.voice.clone();
        let further = move |event| records.further(event);
        counted.log(voice, ledger, further).await
    }
}
