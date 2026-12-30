use bytes::Bytes;
use crustacean_backup::{
    container::{
        path::Folders,
        shelf::{Contents, Shelf, read_whole},
        vault::Purpose,
    },
    file::submission::Place,
    services::LogFile,
};
use crustacean_granules::{
    depot::{Draft, Layout, Opener, Store},
    manifest,
};
use crustacean_native_backup::{shelves::NativeShelf, storeroom::Storeroom};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

#[derive(Clone)]
pub struct NativeOpener(pub Storeroom);

#[derive(Clone)]
pub struct NativeStore(NativeShelf);

pub struct NativeDraft(<NativeShelf as Shelf>::File);

impl Opener for NativeOpener {
    type Store = NativeStore;

    fn open(&self, url: &[u8], layout: Layout) -> Result<NativeStore, Fault> {
        let place = Place {
            url: Bytes::copy_from_slice(url),
            key_file: None,
            proxy: None,
        };
        let purpose = match layout {
            Layout::Backup => Purpose::Backup,
            Layout::Plain => Purpose::Data,
        };
        self.0.shelf_for(&place, purpose).map(NativeStore)
    }
}

impl Store for NativeStore {
    type Draft = NativeDraft;

    fn write_whole(&self, name: &str, contents: &Bytes) -> Operation<()> {
        self.0.store(name, contents.clone())
    }

    fn create(&self, name: &str) -> Operation<NativeDraft> {
        self.0.create(name).map_ok(NativeDraft).boxed_local()
    }

    fn read(&self, name: &str, offset: i64, length: i64) -> Operation<Bytes> {
        let opened = self.0.open(name);
        async move { opened.await?.read(offset, length).await }.boxed_local()
    }

    fn delete(&self, name: &str) -> Result<Operation<()>, Fault> {
        Ok(self.0.delete(name))
    }
}

impl manifest::Shelf for NativeStore {
    fn list(&self) -> Operation<Vec<String>> {
        let listed = self.0.list("", Folders::between("", ""));
        listed
            .map_ok(|files| files.into_iter().map(|file| file.path).collect())
            .boxed_local()
    }

    fn read_whole(&self, name: &str) -> Operation<Bytes> {
        let (shelf, name) = (self.0.clone(), name.to_owned());
        async move { read_whole(&shelf, &name).await }.boxed_local()
    }
}

impl Draft for NativeDraft {
    fn append(&self, contents: Bytes) -> Operation<()> {
        self.0.append(contents)
    }

    fn finish(&self) -> Operation<()> {
        self.0.finish()
    }
}
