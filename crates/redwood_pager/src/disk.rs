use std::{
    cell::{Cell, RefCell},
    ops::Range,
    rc::Rc,
};

use crustacean_runtime::{eventual::Eventual, fault::Fault, host::Operation};
use futures::{FutureExt, future::ready};

use crate::{
    ids::PageId,
    meter::{Access, Count, Origin},
    platform::{PageFile, Platform, Presence},
    turns::{Rank, Turns},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Storage {
    Memory,
    File,
}

pub struct BlockWrite<P> {
    pub page: P,
    pub range: Range<usize>,
    pub id: PageId,
    pub origin: Origin,
    pub rank: Rank,
}

pub struct BlockRead<P> {
    pub landing: P,
    pub range: Range<usize>,
    pub offset: i64,
    pub rank: Rank,
}

pub struct Disk<F: Platform> {
    platform: F,
    storage: Storage,
    growth: i64,
    turns: Rc<Turns>,
    file: RefCell<Option<F::File>>,
    page_bytes: Cell<i64>,
    present: Cell<i64>,
    planned: Cell<i64>,
    extension: RefCell<Eventual<()>>,
}

impl<F: Platform> Disk<F> {
    pub fn new(platform: F, storage: Storage, growth: i64, turns: Rc<Turns>) -> Rc<Self> {
        Rc::new(Self {
            platform,
            storage,
            growth,
            turns,
            file: RefCell::default(),
            page_bytes: Cell::default(),
            present: Cell::default(),
            planned: Cell::default(),
            extension: RefCell::new(Eventual::ready(())),
        })
    }

    pub fn storage(&self) -> Storage {
        self.storage
    }

    pub fn turns(&self) -> &Rc<Turns> {
        &self.turns
    }

    pub fn planned_pages(&self) -> i64 {
        self.planned.get()
    }

    pub fn set_page_bytes(&self, bytes: usize) {
        self.page_bytes.set(bytes as i64);
    }

    pub fn set_file_bytes(&self, bytes: i64) {
        let pages = bytes / self.page_bytes.get();
        self.present.set(pages);
        self.planned.set(pages);
    }

    pub async fn open(&self, path: &str) -> Result<Presence, Fault> {
        match self.storage {
            Storage::Memory => Ok(Presence::Absent),
            Storage::File => {
                let presence = self.platform.presence(path);
                let file = self.platform.open(path, presence).await?;
                self.file.replace(Some(file));
                Ok(presence)
            }
        }
    }

    pub fn close(&self) {
        let file = self.file.take();
        drop(file);
    }

    pub fn cancel_extension(&self) {
        let extension = self.extension.borrow().clone();
        extension.cancel();
    }

    pub fn size(&self) -> Operation<i64> {
        self.with_file(F::File::size)
    }

    pub fn sync(&self) -> Operation<()> {
        self.with_file(F::File::sync)
    }

    pub fn write(self: &Rc<Self>, write: BlockWrite<F::Page>) -> Eventual<()> {
        let turns = self.turns.clone();
        let disk = Rc::downgrade(self);
        Eventual::launch_regardless(async move {
            let _turn = turns.take(write.rank).await?;
            let writable = disk.upgrade().ok_or(Fault::CANCELLED)?.prepare(&write);
            match writable {
                None => Ok(()),
                Some(writable) => {
                    writable.await?;
                    let writing = disk.upgrade().ok_or(Fault::CANCELLED)?.start(&write);
                    writing.await
                }
            }
        })
    }

    pub fn read(self: &Rc<Self>, read: BlockRead<F::Page>) -> Eventual<()> {
        let turns = self.turns.clone();
        let disk = Rc::downgrade(self);
        Eventual::launch_regardless(async move {
            let _turn = turns.take(read.rank.capped()).await?;
            let reading = disk.upgrade().ok_or(Fault::CANCELLED)?.fetch(&read);
            reading.await
        })
    }

    fn fetch(&self, read: &BlockRead<F::Page>) -> Operation<()> {
        self.platform.count(Count::DiskRead);
        self.with_file(|file| file.read(&read.landing, read.range.clone(), read.offset))
    }

    fn start(&self, write: &BlockWrite<F::Page>) -> Operation<()> {
        let offset = i64::from(write.id.0) * write.range.len() as i64;
        self.with_file(|file| file.write(&write.page, write.range.clone(), offset))
    }

    fn prepare(self: &Rc<Self>, write: &BlockWrite<F::Page>) -> Option<Eventual<()>> {
        self.platform.count(Count::DiskWrite);
        self.platform.observe(Access::Write, write.origin);
        match self.storage {
            Storage::Memory => None,
            Storage::File => Some(self.cover(i64::from(write.id.0))),
        }
    }

    fn cover(self: &Rc<Self>, page: i64) -> Eventual<()> {
        if page >= self.planned.get() {
            let earlier = self.extension.borrow().clone();
            let pages = page + self.growth - page % self.growth;
            let extension = Eventual::launch(self.clone().extend(pages, earlier));
            self.extension.replace(extension);
        }
        match page < self.present.get() {
            true => Eventual::ready(()),
            false => self.extension.borrow().clone(),
        }
    }

    async fn extend(self: Rc<Self>, pages: i64, earlier: Eventual<()>) -> Result<(), Fault> {
        self.planned.set(pages);
        earlier.await?;
        let bytes = pages * self.page_bytes.get();
        self.with_file(|file| file.truncate(bytes)).await?;
        self.present.set(pages);
        Ok(())
    }

    fn with_file<T: 'static>(
        &self,
        operate: impl FnOnce(&F::File) -> Operation<T>,
    ) -> Operation<T> {
        self.file
            .borrow()
            .as_ref()
            .map_or_else(|| ready(Err(Fault::CANCELLED)).boxed_local(), operate)
    }
}
