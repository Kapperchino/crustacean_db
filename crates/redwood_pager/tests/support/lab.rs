use std::{cell::RefCell, collections::BTreeMap, ops::Range, rc::Rc};

use bytes::Bytes;
use crustacean_redwood_pager::{
    disk::Storage,
    ids::Version,
    meter::{Access, Count, Meter, Origin},
    page::Dimensions,
    platform::{PageFile, Platform, Presence},
    settings::{Eviction, Settings},
};
use crustacean_runtime::{eventual::Eventual, fault::Fault, host::Operation};
use futures::FutureExt;

use super::{TestPage, World};

const BLOCK: usize = 4096;

struct Unsynced {
    offset: usize,
    bytes: Vec<u8>,
}

#[derive(Default)]
struct Image {
    live: Vec<u8>,
    durable: Option<Vec<u8>>,
    unsynced: Vec<Unsynced>,
}

fn patch(bytes: &mut Vec<u8>, offset: usize, update: &[u8]) {
    let end = offset + update.len();
    if bytes.len() < end {
        bytes.resize(end, 0);
    }
    bytes[offset..end].copy_from_slice(update);
}

#[derive(Clone)]
pub struct Volume {
    world: World,
    images: Rc<RefCell<BTreeMap<String, Rc<RefCell<Image>>>>>,
}

impl Volume {
    pub fn new(world: &World) -> Self {
        Self {
            world: world.clone(),
            images: Rc::default(),
        }
    }

    pub fn crash(&self) {
        let images = self.images.take();
        let survivors = images
            .into_iter()
            .filter_map(|(path, image)| {
                let image = image.borrow();
                let mut bytes = image.durable.clone()?;
                image
                    .unsynced
                    .iter()
                    .flat_map(|write| {
                        write
                            .bytes
                            .chunks(BLOCK)
                            .enumerate()
                            .map(|(place, block)| (write.offset + place * BLOCK, block))
                    })
                    .filter(|_| self.world.below(2) == 0)
                    .for_each(|(offset, block)| patch(&mut bytes, offset, block));
                let survivor = Image {
                    live: bytes.clone(),
                    durable: Some(bytes),
                    unsynced: Vec::new(),
                };
                Some((path, Rc::new(RefCell::new(survivor))))
            })
            .collect();
        self.images.replace(survivors);
    }

    pub fn corrupt(&self, path: &str, offset: usize) {
        let images = self.images.borrow();
        let mut image = images[path].borrow_mut();
        image.live[offset] ^= 0xff;
        let live = image.live.clone();
        image.durable = Some(live);
    }

    pub fn overwrite(&self, path: &str, offset: usize, bytes: &[u8]) {
        let images = self.images.borrow();
        let mut image = images[path].borrow_mut();
        patch(&mut image.live, offset, bytes);
        let live = image.live.clone();
        image.durable = Some(live);
    }

    pub fn contents(&self, path: &str) -> Vec<u8> {
        self.images.borrow()[path].borrow().live.clone()
    }

    pub fn holds(&self, path: &str) -> bool {
        self.images.borrow().contains_key(path)
    }
}

pub struct Handle {
    world: World,
    image: Rc<RefCell<Image>>,
}

impl PageFile<TestPage> for Handle {
    fn size(&self) -> Operation<i64> {
        let size = self.image.borrow().live.len() as i64;
        let latency = self.world.latency();
        async move {
            latency.await?;
            Ok(size)
        }
        .boxed_local()
    }

    fn read(&self, landing: &TestPage, range: Range<usize>, offset: i64) -> Operation<()> {
        let (image, landing) = (self.image.clone(), landing.clone());
        let latency = self.world.erratic_latency();
        async move {
            latency.await?;
            let image = image.borrow();
            let start = (offset as usize).min(image.live.len());
            let end = (start + range.len()).min(image.live.len());
            landing.fill(range.start, &image.live[start..end]);
            Ok(())
        }
        .boxed_local()
    }

    fn write(&self, page: &TestPage, range: Range<usize>, offset: i64) -> Operation<()> {
        assert_eq!(offset as usize % BLOCK, 0);
        assert_eq!(range.len() % BLOCK, 0);
        let bytes = page.raw()[range].to_vec();
        let image = self.image.clone();
        let latency = self.world.latency();
        async move {
            latency.await?;
            let mut image = image.borrow_mut();
            assert!(offset as usize + bytes.len() <= image.live.len());
            patch(&mut image.live, offset as usize, &bytes);
            image.unsynced.push(Unsynced {
                offset: offset as usize,
                bytes,
            });
            Ok(())
        }
        .boxed_local()
    }

    fn truncate(&self, size: i64) -> Operation<()> {
        let image = self.image.clone();
        let latency = self.world.latency();
        async move {
            latency.await?;
            image.borrow_mut().live.resize(size as usize, 0);
            Ok(())
        }
        .boxed_local()
    }

    fn sync(&self) -> Operation<()> {
        let image = self.image.clone();
        let latency = self.world.latency();
        async move {
            latency.await?;
            let mut image = image.borrow_mut();
            image.durable = Some(image.live.clone());
            image.unsynced.clear();
            Ok(())
        }
        .boxed_local()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub version: Version,
    pub record: Bytes,
}

#[derive(Clone)]
pub struct Lab {
    pub world: World,
    pub volume: Volume,
    pub closings: Rc<RefCell<u32>>,
    pub recovery: Rc<RefCell<Result<(), Fault>>>,
}

impl Lab {
    pub fn new(world: &World) -> Self {
        Self {
            world: world.clone(),
            volume: Volume::new(world),
            closings: Rc::default(),
            recovery: Rc::new(RefCell::new(Ok(()))),
        }
    }
}

pub fn settings(page_size: usize, extent_size: usize) -> Settings {
    Settings {
        path: "pages".to_owned(),
        storage: Storage::File,
        page_size,
        extent_size,
        cleanup_window: 0,
        cleanup_tolerance: 0.05,
        concurrent_extent_reads: 4,
        extent_read_size: 8192,
        growth_pages: 20,
        io_slots: 64,
        io_weights: vec![32, 32, 32, 32],
        eviction: Eviction::UpdatedFirst,
        eviction_attempts: 100,
    }
}

impl Meter for Lab {
    fn count(&self, _count: Count) {}

    fn observe(&self, _access: Access, _origin: Origin) {}
}

impl Platform for Lab {
    type Host = World;
    type Page = TestPage;
    type File = Handle;
    type Snapshot = Rc<Snapshot>;

    fn host(&self) -> &World {
        &self.world
    }

    fn blank(&self, dimensions: Dimensions) -> TestPage {
        TestPage::new(dimensions)
    }

    fn presence(&self, path: &str) -> Presence {
        match self.volume.holds(path) {
            true => Presence::Existing,
            false => Presence::Absent,
        }
    }

    fn open(&self, path: &str, _presence: Presence) -> Operation<Handle> {
        let handle = Handle {
            world: self.world.clone(),
            image: self
                .volume
                .images
                .borrow_mut()
                .entry(path.to_owned())
                .or_default()
                .clone(),
        };
        let latency = self.world.latency();
        async move {
            latency.await?;
            Ok(handle)
        }
        .boxed_local()
    }

    fn delete(&self, path: &str) -> Operation<()> {
        self.volume.images.borrow_mut().remove(path);
        Eventual::ready(()).into_future().boxed_local()
    }

    fn snapshot(&self, version: Version, record: &Bytes) -> Rc<Snapshot> {
        Rc::new(Snapshot {
            version,
            record: record.clone(),
        })
    }

    fn is_idle(&self, snapshot: &Rc<Snapshot>) -> bool {
        Rc::strong_count(snapshot) == 1
    }

    fn unlock(&self, _page: &TestPage) -> Operation<()> {
        Eventual::ready(()).into_future().boxed_local()
    }

    fn excuse_page(&self, fault: Fault) -> Fault {
        fault
    }

    fn excuse_blocks(&self, _path: &str, _blocks: Range<i64>, fault: Fault) -> Fault {
        fault
    }

    fn excuse_restart(&self, fault: Fault) -> Fault {
        fault
    }

    fn resized(&self, _page_size: usize) {}

    fn recovered(&self, _presence: Presence) -> Result<(), Fault> {
        *self.recovery.borrow()
    }

    fn drained(&self) -> Result<(), Fault> {
        *self.recovery.borrow()
    }

    fn closed(&self) {
        *self.closings.borrow_mut() += 1;
    }
}
