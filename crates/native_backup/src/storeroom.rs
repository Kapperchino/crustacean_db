use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    container::{
        place::{self, Threshold, list_places, locate},
        vault::{Purpose, list_vaults},
    },
    file::submission::Place,
    tool::office::Requests,
};
use crustacean_native_network::station::Native;
use crustacean_native_web::store::{Books, CredentialFiles, NativeStore};
use crustacean_reactor::offload::Offload;
use crustacean_runtime::fault::Fault;
use crustacean_web::blob::endpoint::Tally;

use crate::{
    lock::Lock,
    place::Gate,
    settings::Tuning,
    shelf::FolderShelf,
    shelves::{Lease, NativeShelf, Site},
    terminal::WallCalendar,
    vault::StoreShelf,
};

#[derive(Clone)]
pub struct Storeroom {
    gate: Gate<Native>,
    files: CredentialFiles,
    books: Rc<Books>,
    leases: Rc<RefCell<BTreeMap<Bytes, Lease>>>,
    pub tuning: Rc<Tuning>,
}

fn readable(text: &Bytes) -> String {
    String::from_utf8_lossy(text).into_owned()
}

impl Storeroom {
    pub fn open(
        host: Native,
        offload: Offload,
        agent_proxy: Option<String>,
        credentials: Vec<String>,
        tuning: Rc<Tuning>,
    ) -> Self {
        Self {
            gate: Gate::open(host.clone(), agent_proxy, tuning.clone()),
            books: Rc::default(),
            leases: Rc::default(),
            tuning,
            files: CredentialFiles {
                paths: credentials.into(),
                offload,
                host,
            },
        }
    }

    pub fn sharing(self, books: Rc<Books>) -> Self {
        Self { books, ..self }
    }

    fn store(&self) -> NativeStore {
        NativeStore::open(
            self.files.clone(),
            self.books.clone(),
            self.tuning.store.clone(),
            self.tuning.wire.clone(),
        )
    }

    pub fn agent_proxy(&self) -> Option<Bytes> {
        self.gate.agent_proxy().map(Bytes::from)
    }

    pub fn calendar(&self) -> WallCalendar {
        WallCalendar {
            versions_per_second: self.tuning.office.versions_per_second,
        }
    }

    pub fn refusal(&self) -> String {
        self.gate.refusal()
    }

    pub fn shelf(&self, place: &Place) -> Result<NativeShelf, Fault> {
        self.shelf_for(place, Purpose::Backup)
    }

    pub fn shelf_for(&self, place: &Place, purpose: Purpose) -> Result<NativeShelf, Fault> {
        let lease = self.lease(place);
        let (url, proxy) = (readable(&place.url), lease.place.proxy.as_ref());
        let located = locate(&self.gate, &url, proxy.map(readable).as_deref())?;
        let mut leases = self.leases.borrow_mut();
        leases
            .entry(place.url.clone())
            .or_insert_with(|| lease.clone());
        let CredentialFiles { host, offload, .. } = self.files.clone();
        let tuning = self.tuning.clone();
        let site = match located {
            place::Place::Folder(root) => {
                Site::Folder(FolderShelf::at(host, offload, tuning, &root))
            }
            place::Place::Store(shelfmark) => {
                let store = self.store();
                Site::Store(StoreShelf::arranged(
                    store, *shelfmark, tuning, &url, purpose,
                ))
            }
        };
        Ok(NativeShelf { site, lease })
    }

    fn lease(&self, place: &Place) -> Lease {
        let CredentialFiles { host, offload, .. } = &self.files;
        let known = self.leases.borrow().get(&place.url).cloned();
        known.unwrap_or_else(|| Lease {
            lock: match &place.key_file {
                Some(path) => Lock::keyed(host, offload, &readable(path)),
                None => Lock::Open,
            },
            place: place.clone(),
        })
    }

    pub async fn containers(self, place: Place) -> Result<Vec<String>, Fault> {
        let (url, proxy) = (readable(&place.url), place.proxy.as_ref().map(readable));
        let list_store = async |shelfmark| {
            let bucket = StoreShelf::bucket(self.store(), shelfmark);
            list_vaults(&bucket).await
        };
        list_places(&self.gate, &url, proxy.as_deref(), list_store).await
    }

    pub fn requests(&self) -> Requests {
        Requests {
            failed: self.books.count(Tally::Failed),
            successful: self.books.count(Tally::Successful),
            bytes_sent: self.books.bytes_sent(),
        }
    }
}
