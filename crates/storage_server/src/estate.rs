use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    iter::successors,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    selector::KeySelector,
    tiling::{Tile, Tiling},
    version::Version,
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    shard_assignment::Holding,
    shard_merging::{Plot, Tenure, estates},
};

pub const ALL_KEYS_END: Bytes = Bytes::from_static(b"\xff\xff");
const WRONG_SHARD: Fault = Fault::genuine(ErrorCode::WRONG_SHARD_SERVER);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layout {
    Logical,
    Physical,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Deed {
    pub shard: u64,
    pub desired: u64,
    pub version: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kinship {
    Tenure,
    Deed,
}

impl Default for Deed {
    fn default() -> Self {
        Self {
            shard: 0,
            desired: 0,
            version: Version(0),
        }
    }
}

pub enum Tenancy<A, M> {
    Unassigned,
    Arriving(A),
    MovingIn(M),
    Readable,
}

impl<A, M> Tenancy<A, M> {
    pub fn holding(&self) -> Holding {
        match self {
            Self::Unassigned => Holding::Unassigned,
            Self::Arriving(_) => Holding::Arriving,
            Self::MovingIn(_) => Holding::MovingIn,
            Self::Readable => Holding::Readable,
        }
    }
}

pub struct Shard<A, M> {
    pub range: KeyRange,
    pub tenancy: Tenancy<A, M>,
    pub deed: Deed,
    pub changed: u64,
}

impl<A, M> Shard<A, M> {
    pub fn holding(&self) -> Holding {
        self.tenancy.holding()
    }

    pub fn is_assigned(&self) -> bool {
        self.holding() != Holding::Unassigned
    }

    pub fn is_readable(&self) -> bool {
        self.holding() == Holding::Readable
    }

    fn plot(&self, kinship: Kinship) -> Plot {
        let tenure = match (kinship, self.holding(), self.deed.version) {
            (Kinship::Deed, _, Version::NONE) => Tenure::Unsettled,
            (_, Holding::Unassigned, _) => Tenure::Unassigned,
            (_, Holding::Readable, _) => Tenure::Readable,
            (_, Holding::Arriving | Holding::MovingIn, _) => Tenure::Unsettled,
        };
        match kinship {
            Kinship::Tenure => Plot {
                tenure,
                shard: 0,
                desired: 0,
            },
            Kinship::Deed => Plot {
                tenure,
                shard: self.deed.shard,
                desired: self.deed.desired,
            },
        }
    }
}

type Held<A, M> = Rc<Shard<A, M>>;

pub struct Lot<A, M> {
    pub range: KeyRange,
    pub shard: Held<A, M>,
}

fn lot<A, M>(tile: Tile<'_, Option<Held<A, M>>>) -> Option<Lot<A, M>> {
    let shard = tile.value.clone()?;
    Some(Lot {
        range: tile.range,
        shard,
    })
}

pub struct Piece<A, M> {
    pub range: KeyRange,
    pub shard: Option<Held<A, M>>,
}

pub struct Survey<A, M> {
    pub pieces: Vec<Piece<A, M>>,
    previous: Vec<Held<A, M>>,
}

impl<A, M> Survey<A, M> {
    pub fn extent(&self) -> Option<KeyRange> {
        let [first, last] = [self.pieces.first()?, self.pieces.last()?];
        KeyRange::new(first.range.begin().clone(), last.range.end().clone()).ok()
    }
}

impl<A, M> Drop for Survey<A, M> {
    fn drop(&mut self) {
        while self.previous.pop().is_some() {}
        while self.pieces.pop().is_some() {}
    }
}

pub struct Estate<H, A, M> {
    host: H,
    physical: RefCell<BTreeMap<u64, Vec<Held<A, M>>>>,
    shards: RefCell<Tiling<Option<Held<A, M>>>>,
    changes: Cell<u64>,
}

impl<H: Host, A, M> Estate<H, A, M> {
    pub fn new(host: H) -> Self {
        Self {
            host,
            physical: RefCell::default(),
            shards: RefCell::new(Tiling::new(None, ALL_KEYS_END)),
            changes: Cell::new(0),
        }
    }

    pub fn changes(&self) -> u64 {
        self.changes.get()
    }

    pub fn at(&self, key: &Bytes) -> Option<Lot<A, M>> {
        lot(self.shards.borrow().at(key))
    }

    pub fn within(&self, range: &KeyRange) -> Vec<Lot<A, M>> {
        self.shards
            .borrow()
            .touching(range)
            .filter_map(lot)
            .collect()
    }

    pub fn all(&self) -> Vec<Lot<A, M>> {
        self.shards.borrow().all().filter_map(lot).collect()
    }

    pub fn is_readable(&self, range: &KeyRange) -> bool {
        let shards = self.shards.borrow();
        shards.touching(range).all(|tile| {
            let shard = tile.value.as_ref();
            shard.is_some_and(|shard| shard.is_readable())
        })
    }

    pub fn has_kept(&self, range: &KeyRange, since: u64) -> bool {
        self.changes() == since || {
            let shards = self.shards.borrow();
            let changed = |shard: &Held<A, M>| shard.changed > since;
            !shards
                .touching(range)
                .any(|tile| tile.value.as_ref().is_some_and(changed))
        }
    }

    pub fn holds(&self, shard: &Held<A, M>) -> bool {
        let physical = self.physical.borrow();
        let held = physical.get(&shard.deed.desired);
        held.is_some_and(|held| held.iter().any(|known| Rc::ptr_eq(known, shard)))
    }

    pub fn is_occupied(&self, desired: u64) -> bool {
        self.physical.borrow().contains_key(&desired)
    }

    fn readable_after(&self, lot: &Lot<A, M>) -> Option<Lot<A, M>> {
        let end = lot.range.end();
        let next = (*end < ALL_KEYS_END).then(|| self.at(end)).flatten();
        next.filter(|next| next.shard.is_readable())
    }

    fn before(&self, key: &Bytes) -> Option<Lot<A, M>> {
        lot(self.shards.borrow().before(key))
    }

    fn readable_before(&self, lot: &Lot<A, M>) -> Option<Lot<A, M>> {
        let begin = lot.range.begin();
        let earlier = (!begin.is_empty()).then(|| self.before(begin)).flatten();
        earlier.filter(|earlier| earlier.shard.is_readable())
    }

    pub fn starting(&self, start: &KeySelector) -> Option<Lot<A, M>> {
        match start.goes_backward() {
            true => self.before(&start.key),
            false => self.at(&start.key),
        }
    }

    pub fn served_around(&self, start: &KeySelector) -> Result<KeyRange, Fault> {
        let first = self
            .starting(start)
            .filter(|first| first.shard.is_readable())
            .ok_or(WRONG_SHARD)?;
        match start.starts_within(&first.range) {
            true => Ok(()),
            false => Err(Fault::violated("a selector starts within its shard")),
        }?;
        let Lot { range, .. } = &first;
        let [begin, end] = [range.begin().clone(), range.end().clone()];
        let served = match start.goes_backward() {
            true => {
                let last = successors(Some(first), |lot| self.readable_before(lot)).last();
                KeyRange::new(last.map_or(begin, |last| last.range.begin().clone()), end)
            }
            false => {
                let last = successors(Some(first), |lot| self.readable_after(lot)).last();
                KeyRange::new(begin, last.map_or(end, |last| last.range.end().clone()))
            }
        };
        served.map_err(Fault::genuine)
    }

    fn report(&self, kind: &'static std::ffi::CStr, desired: u64, range: &KeyRange) {
        let event = Event::new(Severity::Verbose, kind).unnamed();
        self.host.report(
            event
                .detail(c"ShardID", format!("{desired:016x}"))
                .detail(c"Range", range),
        );
    }

    fn withdraw(&self, shard: &Held<A, M>) -> Result<(), Fault> {
        let desired = shard.deed.desired;
        self.report(c"SSPhysicalShardRemoveShard", desired, &shard.range);
        let withdrawn = {
            let mut physical = self.physical.borrow_mut();
            let held = physical
                .get_mut(&desired)
                .ok_or_else(|| Fault::violated("an assigned shard has a physical shard"))?;
            let place = held.iter().position(|known| Rc::ptr_eq(known, shard));
            place.map(|place| held.swap_remove(place))
        };
        drop(withdrawn);
        Ok(())
    }

    fn register(&self, shard: &Held<A, M>) {
        let desired = shard.deed.desired;
        self.report(c"SSPhysicalShardAddShard", desired, &shard.range);
        self.report(c"SSPhysicalShardRemoveRange", desired, &shard.range);
        let replaced: Vec<Held<A, M>> = {
            let mut physical = self.physical.borrow_mut();
            let held = physical.entry(desired).or_default();
            let mut replaced = Vec::new();
            let mut index = 0;
            while index < held.len() {
                match held[index].range.intersects(&shard.range) {
                    true => replaced.push(held.swap_remove(index)),
                    false => index += 1,
                }
            }
            held.push(shard.clone());
            replaced
        };
        drop(replaced);
    }

    fn vacate(&self, range: &KeyRange, deed: Deed) -> Result<(), Fault> {
        for Lot { shard: old, .. } in self.within(range) {
            if old.is_assigned() {
                self.host.report(
                    Event::new(Severity::Verbose, c"StorageServerAddShardClear")
                        .unnamed()
                        .detail(c"NewShardRange", range)
                        .detail(c"Range", &old.range)
                        .detail(c"ShardID", format!("{:016x}", old.deed.desired))
                        .detail(c"NewShardID", format!("{:016x}", deed.desired))
                        .detail(c"NewShardActualID", format!("{:016x}", deed.shard)),
                );
                self.withdraw(&old)?;
            }
        }
        Ok(())
    }

    pub fn place(
        &self,
        layout: Layout,
        range: KeyRange,
        tenancy: Tenancy<A, M>,
        deed: Deed,
    ) -> Result<(), Fault> {
        match range.is_empty() {
            true => Err(Fault::violated("a shard has keys")),
            false => Ok(()),
        }?;
        self.changes.set(self.changes() + 1);
        let shard = Rc::new(Shard {
            range,
            tenancy,
            deed,
            changed: self.changes(),
        });
        match (layout, shard.is_assigned()) {
            (Layout::Physical, false) => self.vacate(&shard.range, deed)?,
            (Layout::Physical | Layout::Logical, _) => {}
        }
        let replaced = {
            let mut shards = self.shards.borrow_mut();
            shards.replace(&shard.range, Some(shard.clone()))
        };
        drop(replaced);
        match (layout, shard.is_assigned()) {
            (Layout::Physical, true) => self.register(&shard),
            (Layout::Physical | Layout::Logical, _) => {}
        }
        Ok(())
    }

    pub fn survey(&self, range: &KeyRange) -> Survey<A, M> {
        let previous = self.within(range).into_iter().map(|lot| lot.shard);
        let previous = previous.collect();
        let shards = self.shards.borrow();
        let first = shards.at(range.begin());
        let last = (*range.end() < ALL_KEYS_END).then(|| shards.at(range.end()));
        let before = first.range.until(range.begin());
        let split = last.filter(|last| last.range.begin() != range.end());
        let pieces = [
            (!before.is_empty()).then(|| Piece {
                range: before,
                shard: first.value.clone(),
            }),
            Some(Piece {
                range: range.clone(),
                shard: None,
            }),
            split.map(|last| Piece {
                range: last.range.since(range.end()),
                shard: last.value.clone(),
            }),
        ];
        Survey {
            pieces: pieces.into_iter().flatten().collect(),
            previous,
        }
    }

    pub fn merge(&self, layout: Layout, kinship: Kinship, range: &KeyRange) -> Result<(), Fault> {
        let near: Vec<Held<A, M>> = {
            let shards = self.shards.borrow();
            let begin = shards.at(range.begin()).range.begin().clone();
            let earlier = shards.before(&begin).range.begin().clone();
            let far = KeyRange::new(earlier, ALL_KEYS_END).map_err(Fault::genuine)?;
            let mut reached = false;
            shards
                .touching(&far)
                .take_while(|tile| {
                    let wanted = !reached;
                    reached = tile.range.begin() >= range.end();
                    wanted
                })
                .filter_map(|tile| tile.value.clone())
                .collect()
        };
        let plots: Vec<Plot> = near.iter().map(|shard| shard.plot(kinship)).collect();
        for estate in estates(&plots) {
            let merged = &near[estate];
            let [first, last] = [&merged[0], &merged[merged.len() - 1]];
            let range = KeyRange::new(first.range.begin().clone(), last.range.end().clone())
                .map_err(Fault::genuine)?;
            let tenancy = match first.is_readable() {
                true => Tenancy::Readable,
                false => Tenancy::Unassigned,
            };
            let deed = match kinship {
                Kinship::Tenure => Deed::default(),
                Kinship::Deed => Deed {
                    version: merged
                        .iter()
                        .map(|shard| shard.deed.version)
                        .fold(first.deed.version, Version::max),
                    ..first.deed
                },
            };
            self.place(layout, range, tenancy, deed)?;
        }
        Ok(())
    }
}
