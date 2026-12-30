use std::{
    cell::{Cell, OnceCell},
    ffi::CStr,
    fs, io,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::address::Address;
use crustacean_native_network::station::Native;
use crustacean_native_vitals::{
    counters::{Counters, Ledger},
    samples::LatencySample,
};
use crustacean_reactor::offload::Offload;
use crustacean_runtime::{
    crew::Crew,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_web::{
    blob::{
        credentials::Files,
        endpoint::{Store, StoreKnobs, Tally},
        knobs::BlobKnobs,
        pool::Pools,
    },
    connection::{Network, Pace, WireKnobs},
    destination::{Destination, Security},
};
use crustacean_wire::uid::Uid;
use futures::FutureExt;

use crate::{
    network::{NativeNote, NativeWeb},
    wire::NativeWire,
};

pub const DEFAULTS: BlobKnobs = BlobKnobs([
    1,
    10,
    10,
    120,
    10,
    60,
    200,
    200,
    50,
    100,
    200,
    45,
    20_000_000,
    5_242_880,
    20,
    20,
    3,
    5,
    1,
    1 << 20,
    0,
    2,
    1_000_000_000,
    1_000_000_000,
    0,
    0,
    60,
    10,
]);
const TALLIES: [&CStr; 6] = [
    c"RequestsSuccessful",
    c"RequestsFailed",
    c"NewConnections",
    c"ExpiredConnections",
    c"ReusedConnections",
    c"FastRetries",
];
const COUNT_INTERVAL: f64 = 10.0;
const LATENCY_INTERVAL: f64 = 120.0;

struct Accounts {
    counters: Rc<Counters>,
    latency: Rc<LatencySample>,
    _reports: Crew,
}

impl Accounts {
    fn open(host: &Native, pools: Rc<Pools<NativeWire>>) -> Self {
        let id = Uid {
            first: fastrand::u64(..),
            second: fastrand::u64(..),
        };
        let counters = Rc::new(Counters::named(&TALLIES));
        let latency = LatencySample::new(c"BlobStoreRequestLatency", id, host.now());
        let ledger = Ledger {
            kind: c"BlobStoreMetrics",
            topic: "BlobStoreMetrics".into(),
            id,
        };
        let reports = Crew::default();
        let books = counters.clone();
        reports.add(
            books.log_every(COUNT_INTERVAL, host.clone(), ledger, move |event| {
                event
                    .detail(c"GlobalConnectionPoolCount", pools.count() as i64)
                    .detail(c"GlobalConnectionPoolSize", pools.connections() as i64)
            }),
        );
        let sample = latency.clone();
        reports.add(sample.log_every(LATENCY_INTERVAL, host.clone()));
        Self {
            counters,
            latency,
            _reports: reports,
        }
    }
}

#[derive(Default)]
pub struct Books {
    pools: Rc<Pools<NativeWire>>,
    sent: Rc<Cell<i64>>,
    accounts: OnceCell<Accounts>,
}

impl Books {
    pub fn count(&self, tally: Tally) -> i64 {
        let accounts = self.accounts.get();
        accounts.map_or(0, |accounts| accounts.counters.total(tally as usize))
    }

    fn accounts(&self, host: &Native) -> &Accounts {
        self.accounts
            .get_or_init(|| Accounts::open(host, self.pools.clone()))
    }

    pub fn bytes_sent(&self) -> i64 {
        self.sent.get()
    }
}

#[derive(Clone)]
pub struct CredentialFiles {
    pub host: Native,
    pub offload: Offload,
    pub paths: Rc<[String]>,
}

fn file_fault(error: &io::Error) -> Fault {
    match error.kind() {
        io::ErrorKind::NotFound => Fault::MISSING,
        _ => Fault::IO,
    }
}

impl Files for CredentialFiles {
    type Host = Native;

    fn host(&self) -> &Native {
        &self.host
    }

    fn paths(&self) -> Vec<String> {
        self.paths.to_vec()
    }

    fn read(&self, path: &str) -> Operation<Bytes> {
        let path = path.to_owned();
        let read = move || {
            let contents = fs::read(path).map_err(|error| file_fault(&error));
            contents.map(Bytes::from)
        };
        let done = self.offload.run(Priority::DISK_IO_COMPLETE, read);
        async move { done.await? }.boxed_local()
    }
}

#[derive(Clone)]
pub struct NativeStore {
    web: NativeWeb,
    knobs: Rc<StoreKnobs>,
    files: CredentialFiles,
    books: Rc<Books>,
}

impl NativeStore {
    pub fn open(
        files: CredentialFiles,
        books: Rc<Books>,
        knobs: Rc<StoreKnobs>,
        wire: Rc<WireKnobs>,
    ) -> Self {
        Self {
            web: NativeWeb {
                host: files.host.clone(),
                knobs: wire,
            },
            knobs,
            books,
            files,
        }
    }
}

impl Network for NativeStore {
    type Host = Native;
    type Connection = NativeWire;
    type Address = Address;
    type Note = NativeNote;

    fn host(&self) -> &Native {
        self.web.host()
    }

    fn knobs(&self) -> &WireKnobs {
        self.web.knobs()
    }

    fn pace(&self) -> Pace {
        self.web.pace()
    }

    fn unique_id(&self) -> String {
        self.web.unique_id()
    }

    fn begin_note(&self, kind: &'static CStr) -> NativeNote {
        self.web.begin_note(kind)
    }

    fn connect(&self, to: &Destination, security: Security) -> Operation<NativeWire> {
        self.web.connect(to, security)
    }

    fn resolve(&self, destination: &Destination) -> Operation<Vec<Address>> {
        self.web.resolve(destination)
    }

    fn secure(&self, tunnel: NativeWire, address: Address) -> Operation<NativeWire> {
        self.web.secure(tunnel, address)
    }
}

impl Store for NativeStore {
    type Files = CredentialFiles;

    fn store_knobs(&self) -> &StoreKnobs {
        &self.knobs
    }

    fn credential_files(&self) -> Option<CredentialFiles> {
        Some(self.files.clone())
    }

    fn pools(&self) -> Rc<Pools<NativeWire>> {
        self.books.pools.clone()
    }

    fn sent(&self) -> Rc<Cell<i64>> {
        self.books.sent.clone()
    }

    fn count(&self, tally: Tally) {
        let host = self.host();
        let counters = &self.books.accounts(host).counters;
        counters.add(host.now(), tally as usize, 1);
    }

    fn measure(&self, seconds: f64) {
        self.books.accounts(self.host()).latency.add(seconds);
    }
}
