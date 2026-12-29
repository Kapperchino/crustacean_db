use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::{Rc, Weak},
};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::Host,
    promise::{Promise, Promised},
};

use crate::{
    delivery::Phase,
    estate::{Deed, Estate, Kinship, Layout, Lot, Tenancy},
    shard_assignment::Holding,
};

pub struct Withheld<C> {
    pub version: Version,
    pub contents: C,
}

pub struct Arriving<C> {
    range: KeyRange,
    phase: Cell<Phase>,
    fetched: Cell<Version>,
    complete: Promise<()>,
    readable: Promise<()>,
    withheld: RefCell<VecDeque<Withheld<C>>>,
    fetch: RefCell<Option<Eventual<()>>>,
}

pub type Grounds<H, C, M> = Estate<H, Rc<Arriving<C>>, M>;

impl<C> Arriving<C> {
    fn new(range: KeyRange, phase: Phase, fetched: Version) -> Self {
        Self {
            range,
            phase: Cell::new(phase),
            fetched: Cell::new(fetched),
            complete: Promise::default(),
            readable: Promise::default(),
            withheld: RefCell::default(),
            fetch: RefCell::default(),
        }
    }

    pub fn begin(range: KeyRange, fetch: impl FnOnce(Weak<Self>) -> Eventual<()>) -> Rc<Self> {
        let arriving = Rc::new(Self::new(range, Phase::AwaitsPrevious, Version::NONE));
        let fetch = fetch(Rc::downgrade(&arriving));
        arriving.fetch.replace(Some(fetch));
        arriving
    }

    fn earlier_part(&self, range: KeyRange) -> Rc<Self> {
        let part = Self::new(range, self.phase(), self.fetched());
        part.fetch.replace(self.fetch.borrow().clone());
        Rc::new(part)
    }

    pub fn range(&self) -> &KeyRange {
        &self.range
    }

    pub fn phase(&self) -> Phase {
        self.phase.get()
    }

    pub fn enter(&self, phase: Phase) {
        self.phase.set(phase);
    }

    pub fn fetched(&self) -> Version {
        self.fetched.get()
    }

    pub fn fetch_at(&self, version: Version) -> Result<(), Fault> {
        match version >= self.fetched() {
            true => Ok(()),
            false => Err(Fault::violated(
                "a shard is never fetched at an older version",
            )),
        }?;
        self.fetched.set(version);
        let mut withheld = self.withheld.borrow_mut();
        let fetched = withheld.partition_point(|update| update.version <= version);
        let superseded = withheld.drain(..fetched).collect::<Vec<_>>();
        drop(withheld);
        drop(superseded);
        Ok(())
    }

    pub fn withhold<T>(
        &self,
        version: Version,
        open: impl FnOnce() -> C,
        add: impl FnOnce(&C) -> T,
    ) -> Result<T, Fault> {
        let mut withheld = self.withheld.borrow_mut();
        let latest = withheld.back().map(|update| update.version);
        if latest.is_none_or(|latest| version > latest) {
            let contents = open();
            withheld.push_back(Withheld { version, contents });
        }
        withheld
            .back()
            .filter(|latest| latest.version == version)
            .map(|latest| add(&latest.contents))
            .ok_or_else(|| Fault::violated("updates are withheld in order"))
    }

    pub fn withholds(&self) -> usize {
        self.withheld.borrow().len()
    }

    pub fn take_withheld(&self) -> Vec<Withheld<C>> {
        self.withheld.take().into()
    }

    pub fn finish_copying(&self) {
        self.complete.settle(Ok(()));
    }

    pub fn open(&self) {
        self.readable.settle(Ok(()));
    }

    pub fn is_copied(&self) -> bool {
        self.complete.is_settled()
    }

    pub fn copied(&self) -> Promised<()> {
        self.complete.promised()
    }

    pub fn opened(&self) -> Promised<()> {
        self.readable.promised()
    }
}

impl<C> Drop for Arriving<C> {
    fn drop(&mut self) {
        self.finish_copying();
        self.open();
    }
}

fn held<H: Host, C, M>(
    grounds: &Grounds<H, C, M>,
    arriving: &Arriving<C>,
) -> Result<Lot<Rc<Arriving<C>>, M>, Fault> {
    grounds
        .at(arriving.range().begin())
        .filter(|lot| lot.shard.is_assigned() && lot.shard.range == *arriving.range())
        .ok_or_else(|| Fault::violated("a fetched shard is still assigned"))
}

pub trait Surveyor {
    type Contents;

    fn layout(&self) -> Layout;
    fn arrive(&self, range: KeyRange) -> Rc<Arriving<Self::Contents>>;
    fn announce(&self, range: &KeyRange, holding: Holding, deed: Deed);
    fn offer(&self, range: &KeyRange);
}

pub fn split<H: Host, M, S: Surveyor>(
    grounds: &Grounds<H, S::Contents, M>,
    surveyor: &S,
    arriving: Rc<Arriving<S::Contents>>,
    boundary: &Bytes,
) -> Result<Rc<Arriving<S::Contents>>, Fault> {
    let layout = surveyor.layout();
    let deed = match layout {
        Layout::Logical => Deed::default(),
        Layout::Physical => held(grounds, &arriving)?.shard.deed,
    };
    let copied = arriving.range().until(boundary);
    let missing = arriving.range().since(boundary);
    let earlier = arriving.earlier_part(copied.clone());
    let placed = Tenancy::Arriving(earlier.clone());
    drop(arriving);
    grounds.place(layout, copied, placed, deed)?;
    if let Layout::Physical = layout {
        surveyor.announce(&missing, Holding::Arriving, deed);
    }
    let later = surveyor.arrive(missing.clone());
    grounds.place(layout, missing, Tenancy::Arriving(later), deed)?;
    Ok(earlier)
}

pub fn publish<H: Host, M, S: Surveyor>(
    grounds: &Grounds<H, S::Contents, M>,
    surveyor: &S,
    arriving: Rc<Arriving<S::Contents>>,
) -> Result<(), Fault> {
    let layout = surveyor.layout();
    let held = held(grounds, &arriving)?.shard.deed;
    let range = arriving.range().clone();
    surveyor.offer(&range);
    arriving.open();
    drop(arriving);
    let (deed, kinship) = match layout {
        Layout::Logical => (Deed::default(), Kinship::Tenure),
        Layout::Physical => (held, Kinship::Deed),
    };
    if let Layout::Physical = layout {
        surveyor.announce(&range, Holding::Readable, deed);
    }
    grounds.place(layout, range.clone(), Tenancy::Readable, deed)?;
    grounds.merge(layout, kinship, &range)
}
