use std::{cell::Cell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    container::{
        describing::{NONE, describe},
        entry::Listed,
        path::Folders,
        shelf::{Contents, Knobs, Presence, Shelf},
    },
    file::{
        depot::{Block, Depth, Persistence, Source},
        submission::Place,
    },
    services::LogFile,
    uid::Uid,
};
use crustacean_core::error::ErrorCode;
use crustacean_native_network::station::Native;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::{
    lock::{Cover, Lock},
    shelf::{FolderBook, FolderPage, FolderShelf},
    vault::{StoreBook, StorePage, StoreShelf},
};

const INVALID_URL: Fault = Fault::genuine(ErrorCode(2314));

macro_rules! either {
    ($kind:ident, $given:expr, $inner:ident => $work:expr) => {
        match $given {
            $kind::Folder($inner) => $work,
            $kind::Store($inner) => $work,
        }
    };
}

#[derive(Clone)]
enum Text {
    Folder(FolderBook),
    Store(StoreBook),
}

#[derive(Clone)]
pub struct Book {
    text: Text,
    cover: Cover,
}

impl Contents for Book {
    fn size(&self) -> Operation<i64> {
        either!(Text, &self.text, book => book.size())
    }

    fn name(&self) -> String {
        either!(Text, &self.text, book => Contents::name(book))
    }

    fn read(&self, offset: i64, bytes: i64) -> Operation<Bytes> {
        let read = either!(Text, &self.text, book => Contents::read(book, offset, bytes));
        let cover = self.cover.clone();
        read.map_ok(move |text| cover.turned(offset, text))
            .boxed_local()
    }
}

impl Source for Book {
    fn name(&self) -> String {
        Contents::name(self)
    }

    fn read(&self, Block { offset, bytes }: Block, _persistence: Persistence) -> Operation<Bytes> {
        Contents::read(self, offset, bytes)
    }
}

#[derive(Clone)]
enum Sheet {
    Folder(FolderPage<Native>),
    Store(StorePage),
}

#[derive(Clone)]
pub struct Page {
    sheet: Sheet,
    cover: Cover,
}

impl LogFile for Page {
    fn name(&self) -> String {
        either!(Sheet, &self.sheet, page => page.name())
    }

    fn size(&self) -> i64 {
        either!(Sheet, &self.sheet, page => page.size())
    }

    fn append(&self, contents: Bytes) -> Operation<()> {
        let contents = self.cover.turned(self.size(), contents);
        either!(Sheet, &self.sheet, page => page.append(contents))
    }

    fn finish(&self) -> Operation<()> {
        either!(Sheet, &self.sheet, page => page.finish())
    }
}

#[derive(Clone)]
pub enum Site {
    Folder(FolderShelf<Native>),
    Store(StoreShelf),
}

#[derive(Clone)]
pub struct Lease {
    pub place: Place,
    pub lock: Lock,
}

#[derive(Clone)]
pub struct NativeShelf {
    pub site: Site,
    pub lease: Lease,
}

impl NativeShelf {
    pub fn settle(&self) -> Operation<()> {
        let settled = match &self.site {
            Site::Folder(_) => ready(Ok(())).boxed_local(),
            Site::Store(shelf) => shelf.settle(),
        };
        let lock = self.lease.lock.clone();
        settled.and_then(|()| lock.ready()).boxed_local()
    }

    pub fn demolish(&self, deleted: Rc<Cell<i32>>) -> Operation<()> {
        match &self.site {
            Site::Folder(shelf) => erase(self.clone(), shelf.clone(), deleted).boxed_local(),
            Site::Store(shelf) => shelf.demolish(deleted),
        }
    }
}

async fn erase(
    shelf: NativeShelf,
    folder: FolderShelf<Native>,
    deleted: Rc<Cell<i32>>,
) -> Result<(), Fault> {
    let description = describe(&shelf, Depth::Surface, NONE).await?;
    let is_backup = !description.snapshots.is_empty() || description.logs.is_some();
    is_backup.then_some(()).ok_or(INVALID_URL)?;
    deleted.set(folder.erase().await?);
    Ok(())
}

impl Shelf for NativeShelf {
    type Host = Native;
    type Contents = Book;
    type File = Page;

    fn host(&self) -> &Native {
        either!(Site, &self.site, shelf => shelf.host())
    }

    fn knobs(&self) -> &Knobs {
        either!(Site, &self.site, shelf => shelf.knobs())
    }

    fn unique_id(&self) -> Uid {
        either!(Site, &self.site, shelf => shelf.unique_id())
    }

    fn url(&self) -> String {
        either!(Site, &self.site, shelf => shelf.url())
    }

    fn find(&self) -> Operation<Presence> {
        either!(Site, &self.site, shelf => shelf.find())
    }

    fn list(&self, folder: &str, folders: Folders) -> Operation<Vec<Listed>> {
        either!(Site, &self.site, shelf => shelf.list(folder, folders))
    }

    fn open(&self, path: &str) -> Operation<Book> {
        let text = match &self.site {
            Site::Folder(shelf) => shelf.open(path).map_ok(Text::Folder).boxed_local(),
            Site::Store(shelf) => shelf.open(path).map_ok(Text::Store).boxed_local(),
        };
        let cover = self.lease.lock.clone().cover(path.to_owned());
        async move {
            let text = text.await?;
            let cover = cover.await?;
            Ok(Book { text, cover })
        }
        .boxed_local()
    }

    fn create(&self, path: &str) -> Operation<Page> {
        let sheet = match &self.site {
            Site::Folder(shelf) => shelf.create(path).map_ok(Sheet::Folder).boxed_local(),
            Site::Store(shelf) => shelf.create(path).map_ok(Sheet::Store).boxed_local(),
        };
        let cover = self.lease.lock.clone().cover(path.to_owned());
        async move {
            let sheet = sheet.await?;
            let cover = cover.await?;
            Ok(Page { sheet, cover })
        }
        .boxed_local()
    }

    fn store(&self, path: &str, contents: Bytes) -> Operation<()> {
        let (site, path) = (self.site.clone(), path.to_owned());
        let cover = self.lease.lock.clone().cover(path.clone());
        async move {
            let contents = cover.await?.turned(0, contents);
            either!(Site, &site, shelf => shelf.store(&path, contents)).await
        }
        .boxed_local()
    }

    fn delete(&self, path: &str) -> Operation<()> {
        either!(Site, &self.site, shelf => shelf.delete(path))
    }
}
