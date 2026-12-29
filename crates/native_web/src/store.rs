use std::{cell::Cell, ffi::CStr, fs, io, rc::Rc};

use bytes::Bytes;
use crustacean_core::address::Address;
use crustacean_native_network::station::Native;
use crustacean_reactor::offload::Offload;
use crustacean_runtime::{fault::Fault, host::Operation, priority::Priority};
use crustacean_web::{
    blob::{
        address::Signature,
        credentials::Files,
        endpoint::{Store, StoreKnobs, Tally},
        knobs::BlobKnobs,
        pool::Pools,
    },
    connection::{Network, Pace, WireKnobs},
    destination::{Destination, Security},
};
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
pub const SIGNATURE: Signature = Signature::Fourth;
const TALLIES: usize = 6;

static STORE_KNOBS: StoreKnobs = StoreKnobs {
    defaults: DEFAULTS,
    signature: SIGNATURE,
    encryption: String::new(),
    deletions: 45,
};

#[derive(Default)]
pub struct Books {
    pools: Rc<Pools<NativeWire>>,
    sent: Rc<Cell<i64>>,
    tallies: [Cell<i64>; TALLIES],
}

impl Books {
    pub fn count(&self, tally: Tally) -> i64 {
        self.tallies[tally as usize].get()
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
    files: CredentialFiles,
    books: Rc<Books>,
}

impl NativeStore {
    pub fn open(files: CredentialFiles, books: Rc<Books>) -> Self {
        Self {
            web: NativeWeb(files.host.clone()),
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
        &STORE_KNOBS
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
        let count = &self.books.tallies[tally as usize];
        count.set(count.get() + 1);
    }

    fn measure(&self, _seconds: f64) {}
}
