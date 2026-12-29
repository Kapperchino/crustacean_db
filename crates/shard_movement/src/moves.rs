use std::{cell::RefCell, rc::Rc};

use crustacean_core::key::KeyRange;
use crustacean_runtime::{event::Event, fault::Fault, last_first::LastFirst};
use futures::future::try_join_all;

use crate::{identity::Id, jobs::Job, partition::Partition, world::World};

#[derive(Clone)]
struct DataMove {
    id: Id,
    clearing: Option<Job>,
}

pub struct Conflict {
    pub keys: KeyRange,
    pub id: Id,
}

struct Observed {
    keys: KeyRange,
    id: Id,
    clearing: Job,
}

pub struct MoveLedger<W: World> {
    world: W,
    held: RefCell<Partition<Option<DataMove>>>,
}

impl<W: World> MoveLedger<W> {
    pub fn new(world: W, whole: &KeyRange) -> Rc<Self> {
        Rc::new(Self {
            world,
            held: RefCell::new(Partition::new(whole, None)),
        })
    }

    pub fn record(&self, keys: &KeyRange, id: Id) {
        self.assign(keys, Some(DataMove { id, clearing: None }));
    }

    pub fn holder(&self, keys: &KeyRange) -> Option<Id> {
        self.held
            .borrow()
            .containing(keys.begin())
            .value
            .as_ref()
            .map(|held| held.id)
    }

    pub fn conflicts(&self, keys: &KeyRange, id: Id) -> Vec<Conflict> {
        self.held
            .borrow()
            .intersecting(keys)
            .filter_map(|segment| {
                segment
                    .value
                    .as_ref()
                    .filter(|held| held.id != id)
                    .map(|held| Conflict {
                        keys: segment.range(),
                        id: held.id,
                    })
            })
            .collect()
    }

    pub async fn clear(self: Rc<Self>, keys: KeyRange) -> Result<(), Fault> {
        let observed: LastFirst<Observed> = self
            .conflicts(&keys, Id::NONE)
            .into_iter()
            .map(|conflict| self.start_clearing(conflict, &keys))
            .collect();
        try_join_all(observed.iter().map(|held| held.clearing.outcome())).await?;
        let cleared: Vec<KeyRange> = observed
            .iter()
            .flat_map(|held| self.still_held(held, &keys))
            .collect();
        cleared.iter().for_each(|keys| self.assign(keys, None));
        Ok(())
    }

    pub fn abandon(&self, id: Id, keys: &KeyRange) {
        match self.conflicts(keys, Id::NONE).first() {
            Some(conflict) => self.world.report(
                Event::error(c"DDEnqueueCancelledDataMoveConflict")
                    .detail(c"DataMoveID", id)
                    .detail(c"CancelledRange", keys)
                    .detail(c"ConflictingDataMoveID", conflict.id)
                    .detail(c"ConflictingRange", &conflict.keys),
            ),
            None => {
                let clearing = Some(Job::start(self.world.clean_up(id, keys)));
                self.assign(keys, Some(DataMove { id, clearing }));
                self.world.report(
                    Event::info(c"DDEnqueuedCancelledDataMove")
                        .detail(c"DataMoveID", id)
                        .detail(c"Range", keys),
                );
            }
        }
    }

    pub fn dismiss(&self, whole: &KeyRange) {
        drop(self.held.replace(Partition::new(whole, None)));
    }

    fn assign(&self, keys: &KeyRange, held: Option<DataMove>) {
        let replaced = self.held.borrow_mut().assign(keys, held);
        drop(replaced);
    }

    fn start_clearing(&self, Conflict { keys, id }: Conflict, cancelled: &KeyRange) -> Observed {
        self.world.report(
            Event::info(c"DDQueueCancelDataMove")
                .detail(c"DataMoveID", id)
                .detail(c"DataMoveRange", &keys)
                .detail(c"Range", cancelled),
        );
        let clearing = self.clearing_at(&keys).unwrap_or_else(|| {
            let clearing = Job::start(self.world.clean_up(id, &keys));
            let held = DataMove {
                id,
                clearing: Some(clearing.clone()),
            };
            *self.held.borrow_mut().value_mut(keys.begin()) = Some(held);
            clearing
        });
        Observed { keys, id, clearing }
    }

    fn clearing_at(&self, keys: &KeyRange) -> Option<Job> {
        self.held
            .borrow()
            .containing(keys.begin())
            .value
            .as_ref()
            .and_then(|held| held.clearing.clone())
    }

    fn still_held(&self, observed: &Observed, keys: &KeyRange) -> Vec<KeyRange> {
        self.held
            .borrow()
            .intersecting(&observed.keys)
            .filter_map(|segment| match segment.value {
                Some(held) if held.id == observed.id => Some(segment.range()),
                other => {
                    let current = other.as_ref().map_or(Id::NONE, |held| held.id);
                    self.world.report(
                        Event::info(c"DataMoveWrittenByConcurrentDataMove")
                            .detail(c"Range", keys)
                            .detail(c"OldRange", &observed.keys)
                            .detail(c"LastObservedDataMoveID", observed.id)
                            .detail(c"CurrentDataMoveID", current),
                    );
                    None
                }
            })
            .collect()
    }
}

pub fn new_move_id(world: &impl World, shard: u64) -> Id {
    let tuning = world.tuning();
    let physical = world.uniform() < tuning.physical_move_odds;
    let kind = match (physical, tuning.physical_experiment.is_on()) {
        (true, _) => PHYSICAL,
        (false, true) => PHYSICAL_EXPERIMENT,
        (false, false) => LOGICAL,
    };
    let version = std::iter::repeat_with(|| world.random_bits() & !0xff | kind)
        .find(|version| !RESERVED_VERSIONS.contains(version))
        .expect("random bits differ eventually");
    Id([shard, version])
}

const LOGICAL: u64 = 0;
const PHYSICAL: u64 = 1;
const PHYSICAL_EXPERIMENT: u64 = 2;
const RESERVED_VERSIONS: [u64; 3] = [0, 0x222_2222, 0x8888_8888];
