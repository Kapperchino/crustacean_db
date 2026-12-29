use std::rc::Rc;

use bytes::Bytes;
use crustacean_backup::{
    container::{
        place::{self, Threshold, list_places, locate},
        vault::list_vaults,
    },
    file::submission::Place,
    tool::office::Requests,
};
use crustacean_native_network::station::Native;
use crustacean_native_web::store::{Books, CredentialFiles, NativeStore};
use crustacean_reactor::offload::Offload;
use crustacean_runtime::fault::Fault;
use crustacean_web::blob::endpoint::Tally;

use crate::{place::Gate, shelf::FolderShelf, shelves::NativeShelf, vault::StoreShelf};

#[derive(Clone)]
pub struct Storeroom {
    gate: Gate<Native>,
    files: CredentialFiles,
    books: Rc<Books>,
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
    ) -> Self {
        Self {
            gate: Gate::open(host.clone(), agent_proxy),
            books: Rc::default(),
            files: CredentialFiles {
                paths: credentials.into(),
                offload,
                host,
            },
        }
    }

    fn store(&self) -> NativeStore {
        NativeStore::open(self.files.clone(), self.books.clone())
    }

    pub fn agent_proxy(&self) -> Option<Bytes> {
        self.gate.agent_proxy().map(Bytes::from)
    }

    pub fn refusal(&self) -> String {
        self.gate.refusal()
    }

    pub fn shelf(&self, place: &Place) -> Result<NativeShelf, Fault> {
        let (url, proxy) = (readable(&place.url), place.proxy.as_ref().map(readable));
        let located = locate(&self.gate, &url, proxy.as_deref())?;
        match (located, &place.key_file) {
            (_, Some(_)) => self
                .gate
                .decline("encrypted backups are not available in this program yet"),
            (place::Place::Folder(root), None) => {
                let CredentialFiles { host, offload, .. } = self.files.clone();
                let shelf = FolderShelf::at(host, offload, &root);
                Ok(NativeShelf::Folder(shelf))
            }
            (place::Place::Store(shelfmark), None) => {
                let shelf = StoreShelf::at(self.store(), *shelfmark, &url);
                Ok(NativeShelf::Store(shelf))
            }
        }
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
