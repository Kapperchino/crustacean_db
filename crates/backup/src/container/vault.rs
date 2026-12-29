use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_web::{
    blob::{
        bucket::{Bucket, Presence},
        endpoint::Store,
        listing::{self, Filter},
        upload::Upload,
    },
    faults::INVALID_ADDRESS,
};

use crate::{
    container::{
        describing::{NONE, describe},
        entry::Listed,
        shelf::Shelf,
    },
    file::depot::Depth,
    trace::unsigned,
};

const DATA: &str = "data/";
const INDEX: &str = "backups/";
const UNKNOWN_BACKUP: Fault = Fault::genuine(ErrorCode(2319));

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Purpose {
    Data,
    Backup,
}

pub struct Vault<S: Store> {
    bucket: Bucket<S>,
    name: String,
    purpose: Purpose,
}

impl<S: Store> Clone for Vault<S> {
    fn clone(&self) -> Self {
        Self {
            bucket: self.bucket.clone(),
            name: self.name.clone(),
            purpose: self.purpose,
        }
    }
}

impl<S: Store> Vault<S> {
    pub fn new(bucket: Bucket<S>, name: String, purpose: Purpose) -> Self {
        Self {
            bucket,
            name,
            purpose,
        }
    }

    pub fn bucket(&self) -> &Bucket<S> {
        &self.bucket
    }

    pub fn object(&self, path: &str) -> String {
        let folder = match self.purpose {
            Purpose::Backup => DATA,
            Purpose::Data => "",
        };
        let separator = match self.name.ends_with('/') {
            true => "",
            false => "/",
        };
        format!("{folder}{}{separator}{path}", self.name)
    }

    fn index(&self) -> String {
        format!("{INDEX}{}", self.name)
    }

    pub async fn presence(self) -> Result<Presence, Fault> {
        self.bucket.presence_of(&self.index()).await
    }

    pub async fn create(self, settle: impl FnOnce() -> Operation<()>) -> Result<(), Fault> {
        self.bucket.create().await?;
        if let Presence::Missing = self.clone().presence().await? {
            self.bucket.write(&self.index(), Bytes::new()).await?;
        }
        settle().await
    }

    pub async fn list(self, folder: String, filter: Filter) -> Result<Vec<Listed>, Fault> {
        let root = self.object("").len();
        let filter: Filter = std::rc::Rc::new(move |path: &str| filter(&path[root..]));
        let objects = self
            .bucket
            .list(&self.object(&folder), listing::Depth::Every, filter)
            .await?;
        Ok(objects
            .into_iter()
            .map(|object| Listed {
                path: object.name[root..].to_owned(),
                bytes: object.bytes,
            })
            .collect())
    }

    pub fn upload(&self, path: &str) -> Upload<S> {
        Upload::start(self.bucket.clone(), self.object(path))
    }

    pub async fn store(self, path: String, contents: Bytes) -> Result<(), Fault> {
        self.bucket.write(&self.object(&path), contents).await
    }

    pub async fn delete(self, path: String) -> Result<(), Fault> {
        self.bucket.delete(&self.object(&path)).await
    }

    pub async fn demolish(
        self,
        url: String,
        deleted: impl Fn() + Clone + 'static,
    ) -> Result<(), Fault> {
        match self.clone().presence().await? {
            Presence::Missing => {
                let kind = c"BackupContainerDoesNotExist";
                let event = unsigned(Severity::Alarm, kind).detail(c"URL", url);
                self.bucket.endpoint.store.host().report(event);
                Err(UNKNOWN_BACKUP)
            }
            Presence::Present => {
                self.bucket
                    .delete_all(&self.object(""), move |_| deleted())
                    .await?;
                self.bucket.delete(&self.index()).await
            }
        }
    }
}

pub async fn demolish_folder(shelf: &impl Shelf, erase: impl FnOnce()) -> Result<(), Fault> {
    let described = describe(shelf, Depth::Surface, NONE).await?;
    match described.snapshots.is_empty() && described.logs.is_none() {
        true => Err(INVALID_ADDRESS),
        false => {
            erase();
            Ok(())
        }
    }
}

pub async fn list_vaults<S: Store>(bucket: &Bucket<S>) -> Result<Vec<String>, Fault> {
    let everything: Filter = std::rc::Rc::new(|_| true);
    let entries = bucket.list(INDEX, listing::Depth::Flat, everything).await?;
    let (address, store) = (&bucket.endpoint.address, &bucket.endpoint.store);
    let parameters = format!("bucket={}", bucket.name);
    let defaults = &store.store_knobs().defaults;
    Ok(entries
        .iter()
        .map(|entry| address.url_of(&entry.name[INDEX.len()..], &parameters, defaults))
        .collect())
}
