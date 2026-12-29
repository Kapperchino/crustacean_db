use std::{cell::Cell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    container::{
        describing::{NONE, describe},
        entry::Listed,
        path::Folders,
        shelf::{Contents, Knobs, Presence, Shelf},
    },
    file::depot::{Block, Depth, Persistence, Source},
    services::LogFile,
    uid::Uid,
};
use crustacean_core::error::ErrorCode;
use crustacean_native_network::station::Native;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::{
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
pub enum Book {
    Folder(FolderBook),
    Store(StoreBook),
}

impl Contents for Book {
    fn size(&self) -> Operation<i64> {
        either!(Self, self, book => book.size())
    }

    fn name(&self) -> String {
        either!(Self, self, book => Contents::name(book))
    }

    fn read(&self, offset: i64, bytes: i64) -> Operation<Bytes> {
        either!(Self, self, book => Contents::read(book, offset, bytes))
    }
}

impl Source for Book {
    fn name(&self) -> String {
        either!(Self, self, book => Contents::name(book))
    }

    fn read(&self, block: Block, persistence: Persistence) -> Operation<Bytes> {
        either!(Self, self, book => Source::read(book, block, persistence))
    }
}

#[derive(Clone)]
pub enum Page {
    Folder(FolderPage<Native>),
    Store(StorePage),
}

impl LogFile for Page {
    fn name(&self) -> String {
        either!(Self, self, page => page.name())
    }

    fn size(&self) -> i64 {
        either!(Self, self, page => page.size())
    }

    fn append(&self, contents: Bytes) -> Operation<()> {
        either!(Self, self, page => page.append(contents))
    }

    fn finish(&self) -> Operation<()> {
        either!(Self, self, page => page.finish())
    }
}

#[derive(Clone)]
pub enum NativeShelf {
    Folder(FolderShelf<Native>),
    Store(StoreShelf),
}

impl NativeShelf {
    pub fn settle(&self) -> Operation<()> {
        match self {
            Self::Folder(_) => ready(Ok(())).boxed_local(),
            Self::Store(shelf) => shelf.settle(),
        }
    }

    pub fn demolish(&self, deleted: Rc<Cell<i32>>) -> Operation<()> {
        match self {
            Self::Folder(shelf) => erase(shelf.clone(), deleted).boxed_local(),
            Self::Store(shelf) => shelf.demolish(deleted),
        }
    }
}

async fn erase(shelf: FolderShelf<Native>, deleted: Rc<Cell<i32>>) -> Result<(), Fault> {
    let description = describe(&shelf, Depth::Surface, NONE).await?;
    let is_backup = !description.snapshots.is_empty() || description.logs.is_some();
    is_backup.then_some(()).ok_or(INVALID_URL)?;
    deleted.set(shelf.erase().await?);
    Ok(())
}

impl Shelf for NativeShelf {
    type Host = Native;
    type Contents = Book;
    type File = Page;

    fn host(&self) -> &Native {
        either!(Self, self, shelf => shelf.host())
    }

    fn knobs(&self) -> &Knobs {
        either!(Self, self, shelf => shelf.knobs())
    }

    fn unique_id(&self) -> Uid {
        either!(Self, self, shelf => shelf.unique_id())
    }

    fn url(&self) -> String {
        either!(Self, self, shelf => shelf.url())
    }

    fn find(&self) -> Operation<Presence> {
        either!(Self, self, shelf => shelf.find())
    }

    fn list(&self, folder: &str, folders: Folders) -> Operation<Vec<Listed>> {
        either!(Self, self, shelf => shelf.list(folder, folders))
    }

    fn open(&self, path: &str) -> Operation<Book> {
        match self {
            Self::Folder(shelf) => shelf.open(path).map_ok(Book::Folder).boxed_local(),
            Self::Store(shelf) => shelf.open(path).map_ok(Book::Store).boxed_local(),
        }
    }

    fn create(&self, path: &str) -> Operation<Page> {
        match self {
            Self::Folder(shelf) => shelf.create(path).map_ok(Page::Folder).boxed_local(),
            Self::Store(shelf) => shelf.create(path).map_ok(Page::Store).boxed_local(),
        }
    }

    fn store(&self, path: &str, contents: Bytes) -> Operation<()> {
        either!(Self, self, shelf => shelf.store(path, contents))
    }

    fn delete(&self, path: &str) -> Operation<()> {
        either!(Self, self, shelf => shelf.delete(path))
    }
}
