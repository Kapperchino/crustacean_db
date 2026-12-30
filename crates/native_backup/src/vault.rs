use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use bytes::{Bytes, BytesMut};
use crustacean_backup::{
    container::{
        entry::Listed,
        path::Folders,
        place::Shelfmark,
        shelf::{Contents, Presence, Shelf},
        vault::{Purpose, Vault},
    },
    file::depot::{Block, Persistence, Source},
    services::LogFile,
    uid::Uid,
};
use crustacean_native_network::station::Native;
use crustacean_native_web::store::NativeStore;
use crustacean_runtime::{
    eventual::Eventual, fault::Fault, host::Operation, permits::Permits, priority::Priority,
};
use crustacean_web::{
    blob::{
        bucket::{self, Bucket},
        endpoint::Endpoint,
        knobs::Knob,
        listing::Filter,
        upload::Upload,
    },
    connection::Network,
};
use futures::FutureExt;

use crate::{settings::Tuning, shelf::random_id};

type Desk = crustacean_backup::container::shelf::Knobs;

struct Item {
    vault: Vault<NativeStore>,
    path: String,
    bytes: RefCell<Option<Eventual<i64>>>,
    blocks: RefCell<BTreeMap<i64, Eventual<Bytes>>>,
    reads: Rc<Permits<Native>>,
}

impl Item {
    fn knob(&self, knob: Knob) -> i64 {
        self.vault.bucket().endpoint.knob(knob)
    }

    async fn fetch(self: Rc<Self>, offset: i64, bytes: i64) -> Result<Bytes, Fault> {
        let object = self.vault.object(&self.path);
        self.vault.bucket().read(&object, offset, bytes).await
    }

    fn size(self: &Rc<Self>) -> Eventual<i64> {
        let mut known = self.bytes.borrow_mut();
        let measured = known.get_or_insert_with(|| {
            let item = self.clone();
            Eventual::launch(async move {
                let object = item.vault.object(&item.path);
                item.vault.bucket().bytes_of(&object).await
            })
        });
        measured.clone()
    }

    fn block(self: &Rc<Self>, number: i64) -> Eventual<Bytes> {
        let mut blocks = self.blocks.borrow_mut();
        let block = blocks.entry(number).or_insert_with(|| {
            let item = self.clone();
            Eventual::launch(async move {
                let permit = item.reads.clone().take(1, Priority::DEFAULT_YIELD).await?;
                let bytes = item.knob(Knob::ReadBlockSize);
                let read = item.fetch(number * bytes, bytes).await;
                drop(permit);
                read
            })
        });
        block.clone()
    }

    fn shrink(&self) {
        let limit = self.knob(Knob::ReadCacheBlocksPerFile) as usize;
        let mut blocks = self.blocks.borrow_mut();
        while blocks.len() > limit {
            blocks.pop_first();
        }
    }

    async fn gather(self: Rc<Self>, offset: i64, bytes: i64) -> Result<Bytes, Fault> {
        let size = self.size().await?;
        let end = size.min(offset + bytes);
        let block_bytes = self.knob(Knob::ReadBlockSize);
        let numbers = match offset < end {
            true => offset / block_bytes..(end - 1) / block_bytes + 1,
            false => 0..0,
        };
        let blocks: Vec<_> = numbers.map(|number| (number, self.block(number))).collect();
        let mut gathered = BytesMut::with_capacity((end - offset).max(0) as usize);
        for (number, block) in blocks {
            let block = block.await.inspect_err(|_| {
                self.blocks.borrow_mut().remove(&number);
            })?;
            let start = number * block_bytes;
            let within = |place: i64| (place - start).clamp(0, block.len() as i64) as usize;
            gathered.extend_from_slice(&block[within(offset)..within(end)]);
        }
        self.shrink();
        Ok(gathered.freeze())
    }
}

#[derive(Clone)]
pub struct StoreBook(Rc<Item>);

impl Contents for StoreBook {
    fn size(&self) -> Operation<i64> {
        self.0.size().into_future().boxed_local()
    }

    fn name(&self) -> String {
        self.0.path.clone()
    }

    fn read(&self, offset: i64, bytes: i64) -> Operation<Bytes> {
        let item = self.0.clone();
        match item.knob(Knob::EnableReadCache) {
            0 => item.fetch(offset, bytes).boxed_local(),
            _ => item.gather(offset, bytes).boxed_local(),
        }
    }
}

impl Source for StoreBook {
    fn name(&self) -> String {
        self.0.path.clone()
    }

    fn read(&self, Block { offset, bytes }: Block, _persistence: Persistence) -> Operation<Bytes> {
        Contents::read(self, offset, bytes)
    }
}

struct Shipment {
    path: String,
    upload: Rc<Upload<NativeStore>>,
    bytes: Cell<i64>,
}

impl Drop for Shipment {
    fn drop(&mut self) {
        self.upload.abandon();
    }
}

#[derive(Clone)]
pub struct StorePage(Rc<Shipment>);

impl LogFile for StorePage {
    fn name(&self) -> String {
        self.0.path.clone()
    }

    fn size(&self) -> i64 {
        self.0.bytes.get()
    }

    fn append(&self, contents: Bytes) -> Operation<()> {
        let shipment = self.0.clone();
        let offset = shipment.bytes.get();
        shipment.bytes.set(offset + contents.len() as i64);
        let accepted = shipment.upload.accept(offset, contents.len());
        async move {
            accepted?;
            shipment.upload.clone().write(contents).await
        }
        .boxed_local()
    }

    fn finish(&self) -> Operation<()> {
        let shipment = self.0.clone();
        async move { shipment.upload.finish().await }.boxed_local()
    }
}

#[derive(Clone)]
pub struct StoreShelf {
    vault: Vault<NativeStore>,
    url: Rc<str>,
    tuning: Rc<Tuning>,
}

impl StoreShelf {
    pub fn at(store: NativeStore, shelfmark: Shelfmark, tuning: Rc<Tuning>, url: &str) -> Self {
        Self::arranged(store, shelfmark, tuning, url, Purpose::Backup)
    }

    pub fn arranged(
        store: NativeStore,
        shelfmark: Shelfmark,
        tuning: Rc<Tuning>,
        url: &str,
        purpose: Purpose,
    ) -> Self {
        let name = shelfmark.name.clone();
        let bucket = Self::bucket(store, shelfmark);
        Self {
            vault: Vault::new(bucket, name, purpose),
            url: url.into(),
            tuning,
        }
    }

    pub fn bucket(store: NativeStore, shelfmark: Shelfmark) -> Bucket<NativeStore> {
        Bucket {
            endpoint: Rc::new(Endpoint::open(store, shelfmark.address)),
            name: shelfmark.bucket,
        }
    }

    pub fn settle(&self) -> Operation<()> {
        let settle = || std::future::ready(Ok(())).boxed_local();
        self.vault.clone().create(settle).boxed_local()
    }

    pub fn demolish(&self, deleted: Rc<Cell<i32>>) -> Operation<()> {
        let count = move || deleted.set(deleted.get() + 1);
        let url = self.url.to_string();
        self.vault.clone().demolish(url, count).boxed_local()
    }
}

impl Shelf for StoreShelf {
    type Host = Native;
    type Contents = StoreBook;
    type File = StorePage;

    fn host(&self) -> &Native {
        self.vault.bucket().endpoint.store.host()
    }

    fn knobs(&self) -> &Desk {
        &self.tuning.shelf
    }

    fn unique_id(&self) -> Uid {
        random_id(self.host())
    }

    fn url(&self) -> String {
        self.url.to_string()
    }

    fn find(&self) -> Operation<Presence> {
        let presence = self.vault.clone().presence();
        async move {
            Ok(match presence.await? {
                bucket::Presence::Present => Presence::Present,
                bucket::Presence::Missing => Presence::Missing,
            })
        }
        .boxed_local()
    }

    fn list(&self, folder: &str, folders: Folders) -> Operation<Vec<Listed>> {
        let filter: Filter = Rc::new(move |path: &str| folders.admits(path));
        let vault = self.vault.clone();
        vault.list(folder.to_owned(), filter).boxed_local()
    }

    fn open(&self, path: &str) -> Operation<StoreBook> {
        let reads = self
            .vault
            .bucket()
            .endpoint
            .knob(Knob::ConcurrentReadsPerFile);
        let book = StoreBook(Rc::new(Item {
            vault: self.vault.clone(),
            path: path.to_owned(),
            bytes: RefCell::default(),
            blocks: RefCell::default(),
            reads: Permits::new(self.host().clone(), reads),
        }));
        std::future::ready(Ok(book)).boxed_local()
    }

    fn create(&self, path: &str) -> Operation<StorePage> {
        let page = StorePage(Rc::new(Shipment {
            upload: Rc::new(self.vault.upload(path)),
            path: path.to_owned(),
            bytes: Cell::default(),
        }));
        std::future::ready(Ok(page)).boxed_local()
    }

    fn store(&self, path: &str, contents: Bytes) -> Operation<()> {
        let vault = self.vault.clone();
        vault.store(path.to_owned(), contents).boxed_local()
    }

    fn delete(&self, path: &str) -> Operation<()> {
        self.vault.clone().delete(path.to_owned()).boxed_local()
    }
}
