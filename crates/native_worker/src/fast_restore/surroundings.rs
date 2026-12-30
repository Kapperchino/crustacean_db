use std::{
    cell::Cell,
    collections::BTreeMap,
    ffi::{CStr, CString},
    rc::Rc,
};

use crustacean_backup::{
    restore::role::{Counters as Tallies, Surroundings, Title, Usage},
    uid::Uid as OfficialId,
};
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_vitals::process::Process;
use crustacean_runtime::{crew::Crew, host::Host};
use crustacean_wire::uid::Uid;

use crate::{
    blob_manager::peers::official,
    counters::{Counters, Ledger},
    voice::Voice,
};

const LOADED: [&CStr; 6] = [
    c"LoadedRangeBytes",
    c"LoadedLogBytes",
    c"SentBytes",
    c"SampledRangeBytes",
    c"SampledLogBytes",
    c"OldLogMutations",
];
const APPLIED: [&CStr; 15] = [
    c"ReceivedBytes",
    c"ReceivedWeightedMutations",
    c"ReceivedMutations",
    c"ReceivedAtomicOps",
    c"AppliedBytes",
    c"AppliedWeightedBytes",
    c"AppliedMutations",
    c"AppliedAtomicOps",
    c"AppliedTxns",
    c"AppliedTxnRetries",
    c"FetchKeys",
    c"FetchTxns",
    c"FetchTxnRetries",
    c"ClearOps",
    c"ClearTxns",
];

thread_local! {
    static KINDS: std::cell::RefCell<BTreeMap<String, &'static CStr>> = const {
        std::cell::RefCell::new(BTreeMap::new())
    };
}

fn kind(name: String) -> &'static CStr {
    KINDS.with_borrow_mut(|kinds| {
        *kinds.entry(name.clone()).or_insert_with(|| {
            let name = CString::new(name).unwrap_or_default();
            Box::leak(name.into_boxed_c_str())
        })
    })
}

pub struct BatchCounters {
    voice: Voice,
    counters: Rc<Counters>,
    _crew: Crew,
}

impl BatchCounters {
    fn open(voice: &Voice, title: Title, batch: i32) -> Self {
        let names: &[&'static CStr] = match title {
            Title::Applier => &APPLIED,
            Title::Loader | Title::Controller => &LOADED,
        };
        let metrics = format!("Restore{title}Metrics");
        let ledger = Ledger {
            kind: kind(format!("Fast{metrics}{batch}")),
            topic: format!("{}/{metrics}/{batch}", official(voice.id)).into(),
            id: voice.id,
        };
        let counters = Rc::new(Counters::named(names));
        let crew = Crew::default();
        crew.add(
            counters
                .clone()
                .log(voice.clone(), ledger, std::convert::identity),
        );
        Self {
            voice: voice.clone(),
            counters,
            _crew: crew,
        }
    }
}

impl Tallies for BatchCounters {
    fn add(&self, counter: usize, amount: i64) {
        self.counters.add(self.voice.now(), counter, amount);
    }
}

#[derive(Clone, Copy, Debug)]
struct Reading {
    at: f64,
    cpu_seconds: f64,
}

#[derive(Clone)]
pub struct NativeSurroundings {
    pub title: Title,
    pub voice: Voice,
    pub database: NativeDatabase,
    earlier: Rc<Cell<Option<Reading>>>,
}

impl NativeSurroundings {
    pub fn new(title: Title, voice: Voice, database: &NativeDatabase) -> Self {
        Self {
            title,
            voice,
            database: database.clone(),
            earlier: Rc::default(),
        }
    }
}

pub fn unique() -> OfficialId {
    official(Uid::random())
}

impl Surroundings for NativeSurroundings {
    type Host = Voice;
    type Database = NativeDatabase;
    type Counters = BatchCounters;

    fn host(&self) -> &Voice {
        &self.voice
    }

    fn database(&self) -> &NativeDatabase {
        &self.database
    }

    fn counters(&self, batch: i32) -> BatchCounters {
        BatchCounters::open(&self.voice, self.title, batch)
    }

    fn usage(&self) -> Option<Usage> {
        let process = Process::own()?;
        let now = Reading {
            at: self.voice.now(),
            cpu_seconds: process.cpu_seconds,
        };
        let earlier = self.earlier.replace(Some(now))?;
        let elapsed = (now.at - earlier.at).max(f64::EPSILON);
        Some(Usage {
            cpu_percent: 100.0 * (now.cpu_seconds - earlier.cpu_seconds) / elapsed,
            memory: process.virtual_bytes as f64,
            resident_memory: process.resident_bytes as f64,
        })
    }

    fn process_memory(&self) -> i64 {
        Process::own().map_or(0, |process| process.virtual_bytes as i64)
    }

    fn unique_id(&self) -> OfficialId {
        unique()
    }
}
