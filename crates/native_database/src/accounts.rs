use std::{cell::RefCell, ffi::CStr, rc::Rc};

use crustacean_cipher::{
    fetching::Kind,
    vault::{Tally, Vault},
};
use crustacean_native_network::station::Native;
use crustacean_native_vitals::{
    counters::{Counters, Ledger},
    samples::LatencySample,
};
use crustacean_runtime::{crew::Crew, host::Host};
use crustacean_wire::uid::Uid;

use crate::ciphers::{CipherOf, Usage};

const NOBODY: Uid = Uid {
    first: 0,
    second: 0,
};

macro_rules! joined {
    ($usage:literal, $name:literal) => {
        match CStr::from_bytes_with_nul(concat!($usage, $name, "\0").as_bytes()) {
            Ok(name) => name,
            Err(_) => c"",
        }
    };
}

struct Names {
    counters: [&'static CStr; 2],
    known: &'static CStr,
    latest: &'static CStr,
}

macro_rules! names {
    ($usage:literal) => {
        Names {
            counters: [
                joined!($usage, "EncryptCPUTimeNS"),
                joined!($usage, "DecryptCPUTimeNS"),
            ],
            known: joined!($usage, "GetCipherKeysLatency"),
            latest: joined!($usage, "GetLatestCipherKeysLatency"),
        }
    };
}

const TALLIES: [&CStr; 6] = [
    c"CipherKeyCacheHit",
    c"CipherKeyCacheMiss",
    c"CipherKeyCacheExpired",
    c"LatestCipherKeyCacheHit",
    c"LatestCipherKeyCacheMiss",
    c"LatestCipherKeyCacheNeedsRefresh",
];
const WHOLE: Names = Names {
    counters: [c"", c""],
    known: c"GetCipherKeysLatency",
    latest: c"GetLatestCipherKeysLatency",
};
const USAGES: [Names; 8] = [
    names!("TLog"),
    names!("TLogPostResolution"),
    names!("KVMemory"),
    names!("KVRedwood"),
    names!("BlobGranule"),
    names!("Backup"),
    names!("Restore"),
    names!("Test"),
];

const fn place(usage: Usage) -> usize {
    match usage {
        Usage::Log => 0,
        Usage::LogAfterResolution => 1,
        Usage::StateStore => 2,
        Usage::Granule => 4,
        Usage::Backup => 5,
        Usage::Restore => 6,
    }
}

struct Latencies {
    known: Rc<LatencySample>,
    latest: Rc<LatencySample>,
}

impl Latencies {
    fn open(host: &Native, crew: &Crew, names: &Names) -> Self {
        let [known, latest] = [names.known, names.latest].map(|name| sample(host, crew, name));
        Self { known, latest }
    }

    fn add(&self, kind: Kind, seconds: f64) {
        match kind {
            Kind::Known => self.known.add(seconds),
            Kind::Latest => self.latest.add(seconds),
        }
    }
}

fn sample(host: &Native, crew: &Crew, name: &'static CStr) -> Rc<LatencySample> {
    let sample = LatencySample::new(name, NOBODY, host.now());
    crew.add(sample.clone().log(host.clone()));
    sample
}

pub struct Accounts {
    counters: Rc<Counters>,
    whole: Latencies,
    metadata: Rc<LatencySample>,
    usages: Vec<Latencies>,
    _reports: Crew,
}

impl Accounts {
    pub fn open(host: &Native, vault: Rc<RefCell<Vault<CipherOf>>>) -> Self {
        let reports = Crew::default();
        let used = USAGES.iter().flat_map(|names| names.counters);
        let names: Vec<_> = TALLIES.into_iter().chain(used).collect();
        let counters = Rc::new(Counters::named(&names));
        let ledger = Ledger {
            kind: c"BlobCipherMetrics",
            topic: "".into(),
            id: NOBODY,
        };
        let logged = counters.clone().log(host.clone(), ledger, move |event| {
            event.detail(c"CacheSize", vault.borrow().counted() as i64)
        });
        reports.add(logged);
        Self {
            counters,
            whole: Latencies::open(host, &reports, &WHOLE),
            metadata: sample(host, &reports, c"GetBlobMetadataLatency"),
            usages: USAGES
                .iter()
                .map(|names| Latencies::open(host, &reports, names))
                .collect(),
            _reports: reports,
        }
    }

    pub fn count(&self, now: f64, tally: Tally) {
        self.counters.add(now, tally as usize, 1);
    }

    pub fn total(&self, tally: Tally) -> i64 {
        self.counters.total(tally as usize)
    }

    pub fn measure(&self, usage: Usage, kind: Kind, seconds: f64) {
        self.whole.add(kind, seconds);
        self.usages[place(usage)].add(kind, seconds);
    }

    pub fn measure_metadata(&self, seconds: f64) {
        self.metadata.add(seconds);
    }
}
