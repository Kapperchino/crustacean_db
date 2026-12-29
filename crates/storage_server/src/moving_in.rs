use std::{
    cell::{Ref, RefCell},
    rc::Rc,
};

use crustacean_core::{
    chained::{ChainedMap, Scatter},
    key::KeyRange,
    version::Version,
};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::Host,
    promise::{Promise, Promised},
};

use crate::{
    estate::{Estate, Lot, Tenancy},
    feed::Audience,
    moving_ranges::{Admission, Touch, admit, affected},
    moving_updates::{Backlog, UpdateStore},
    shard_fetch::{Occupancy, Phase},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct MoveId(pub [u64; 2]);

impl Scatter for MoveId {
    fn scatter(&self) -> u64 {
        self.0[0]
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Record<K> {
    pub id: MoveId,
    pub movement: [u64; 2],
    pub ranges: Vec<KeyRange>,
    pub created: Version,
    pub watermark: Version,
    pub phase: Phase,
    pub checkpoints: Vec<K>,
}

impl<K> Record<K> {
    pub fn new(id: MoveId, movement: [u64; 2], created: Version) -> Self {
        Self {
            id,
            movement,
            ranges: Vec::new(),
            created,
            watermark: created,
            phase: Phase::Fetching,
            checkpoints: Vec::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Abandonment {
    Earlier,
    Now,
}

pub struct Moving<K, S> {
    record: RefCell<Record<K>>,
    backlog: Backlog<S>,
    started: f64,
    complete: Promise<()>,
    readable: Promise<()>,
}

impl<K, S: UpdateStore + 'static> Moving<K, S> {
    pub fn new(record: Record<K>, store: S, started: f64) -> Self {
        Self {
            record: RefCell::new(record),
            backlog: Backlog::new(store),
            started,
            complete: Promise::default(),
            readable: Promise::default(),
        }
    }

    pub fn record(&self) -> Ref<'_, Record<K>> {
        self.record.borrow()
    }

    pub fn backlog(&self) -> &Backlog<S> {
        &self.backlog
    }

    pub fn started(&self) -> f64 {
        self.started
    }

    pub fn id(&self) -> MoveId {
        self.record().id
    }

    pub fn phase(&self) -> Phase {
        self.record().phase
    }

    pub fn enter(&self, phase: Phase) {
        self.record.borrow_mut().phase = phase;
    }

    pub fn advance(&self, watermark: Version) {
        self.record.borrow_mut().watermark = watermark;
    }

    pub fn adopt(&self, checkpoints: Vec<K>) {
        let mut record = self.record.borrow_mut();
        let earlier = std::mem::replace(&mut record.checkpoints, checkpoints);
        drop(record);
        drop(earlier);
    }

    pub fn admit(&self, range: &KeyRange) -> Result<(), Fault> {
        let ranges = &mut self.record.borrow_mut().ranges;
        match admit(ranges, range)? {
            Admission::Known => {}
            Admission::Added(place) => ranges.insert(place, range.clone()),
        }
        Ok(())
    }

    pub fn affected(&self, touch: Touch) -> Result<Option<KeyRange>, Fault> {
        let record = self.record();
        let audiences = record
            .ranges
            .iter()
            .map(|range| Audience::new(range.begin(), range.end()));
        let place = affected(audiences, touch)?;
        Ok(place.map(|place| record.ranges[place].clone()))
    }

    pub fn abandon(&self) -> Abandonment {
        match self.phase() {
            Phase::Cancelled | Phase::Failed => Abandonment::Earlier,
            _ => {
                self.enter(Phase::Cancelled);
                self.backlog.updates().borrow_mut().abandon();
                Abandonment::Now
            }
        }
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

pub struct MovingIn<K, S: UpdateStore + 'static> {
    transfer: RefCell<Option<Eventual<()>>>,
    moving: Rc<Moving<K, S>>,
}

impl<K, S: UpdateStore + 'static> MovingIn<K, S> {
    pub fn begin(
        moving: Moving<K, S>,
        transfer: impl FnOnce(Rc<Moving<K, S>>) -> Eventual<()>,
    ) -> Rc<Self> {
        let moving = Rc::new(moving);
        let transfer = match moving.phase() {
            Phase::Pending => None,
            _ => Some(transfer(moving.clone())),
        };
        Rc::new(Self {
            transfer: RefCell::new(transfer),
            moving,
        })
    }

    pub fn moving(&self) -> &Rc<Moving<K, S>> {
        &self.moving
    }
}

impl<K, S: UpdateStore + 'static> Drop for MovingIn<K, S> {
    fn drop(&mut self) {
        self.moving.finish_copying();
        self.moving.open();
        drop(self.transfer.take());
    }
}

pub trait Registrar {
    type Checkpoint;
    type Store: UpdateStore + 'static;

    fn report_cancelled(&self, moving: &Moving<Self::Checkpoint, Self::Store>);
    fn log_record(&self, moving: &Moving<Self::Checkpoint, Self::Store>, phase: Phase);
}

pub fn cancel<R: Registrar>(registrar: &R, moving: &Moving<R::Checkpoint, R::Store>) {
    registrar.report_cancelled(moving);
    match moving.abandon() {
        Abandonment::Now => registrar.log_record(moving, Phase::Cancelled),
        Abandonment::Earlier => {}
    }
}

pub type Mover<K, S> = Rc<MovingIn<K, S>>;

pub struct Moves<K, S: UpdateStore + 'static>(RefCell<ChainedMap<MoveId, Mover<K, S>>>);

impl<K, S: UpdateStore + 'static> Default for Moves<K, S> {
    fn default() -> Self {
        Self(RefCell::default())
    }
}

impl<K, S: UpdateStore + 'static> Moves<K, S> {
    pub fn all(&self) -> Vec<Mover<K, S>> {
        let moves = self.0.borrow();
        moves.iter().map(|(_, mover)| mover.clone()).collect()
    }

    pub fn get(&self, id: MoveId) -> Option<Mover<K, S>> {
        self.0.borrow().get(&id).cloned()
    }

    pub fn started_by(&self, movement: [u64; 2], created: Version) -> Option<Mover<K, S>> {
        self.all().into_iter().find(|mover| {
            let record = mover.moving().record();
            record.movement == movement && record.created == created
        })
    }

    pub fn add(&self, mover: Mover<K, S>) -> Result<(), Fault> {
        let id = mover.moving().id();
        match self.get(id) {
            Some(_) => Err(Fault::violated("a shard moves in once")),
            None => Ok(()),
        }?;
        self.0.borrow_mut().insert(id, mover);
        Ok(())
    }

    pub fn forget(&self, id: MoveId) {
        let forgotten = self.0.borrow_mut().remove(&id);
        drop(forgotten);
    }

    pub fn clear(&self) {
        let forgotten = self.all();
        self.0.borrow_mut().clear();
        drop(forgotten);
    }
}

pub type Premises<H, A, K, S> = Estate<H, A, Mover<K, S>>;

pub fn holds<H: Host, A, K, S: UpdateStore + 'static>(
    premises: &Premises<H, A, K, S>,
    moving: &Moving<K, S>,
) -> Occupancy {
    let ranges = match moving.phase() {
        Phase::Cancelled | Phase::Failed => moving.record().ranges.clone(),
        _ => Vec::new(),
    };
    let is_held = ranges.iter().any(|range| {
        let lots = premises.within(range);
        lots.iter().any(|lot| is_moved_by(lot, moving))
    });
    match is_held {
        true => Occupancy::Held,
        false => Occupancy::Vacant,
    }
}

pub fn is_moved_by<A, K, S: UpdateStore + 'static>(
    lot: &Lot<A, Mover<K, S>>,
    moving: &Moving<K, S>,
) -> bool {
    match &lot.shard.tenancy {
        Tenancy::MovingIn(mover) => mover.moving().id() == moving.id(),
        Tenancy::Unassigned | Tenancy::Arriving(_) | Tenancy::Readable => false,
    }
}
