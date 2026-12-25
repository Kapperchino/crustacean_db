use std::{
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Setting},
    priority::Priority,
};

use crate::{
    identity::{Id, describe},
    jobs::Job,
    measurement::{Dial, Gauge},
    metrics::{Metrics, UNLIMITED},
    partition::{Partition, covers, span},
    queue::whole,
    survey::{Meter, Survey},
    team::{Side, Team},
    territory::{Change, Novelty, Residence},
    world::Counterpart,
};

const NOWHERE: u64 = Id::NONE.0[0];
const ANONYMOUS: u64 = Id::ANONYMOUS_MOVE.0[0];

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct PhysicalTuning {
    pub largest_shard: i64,
    pub transition_time: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Transition {
    Unneeded { since: f64 },
    Underway { since: f64 },
}

struct PhysicalShard {
    metrics: Metrics,
    teams: Vec<Team>,
    ranges: BTreeMap<Bytes, Holding>,
}

struct Holding {
    keys: KeyRange,
    _tracking: Job,
}

impl PhysicalShard {
    fn hold<G: Ground>(&mut self, ground: &G, keys: KeyRange) {
        let tracking = Job::start(follow(ground.clone(), keys.clone()));
        let replaced = self.ranges.insert(
            keys.begin().clone(),
            Holding {
                keys,
                _tracking: tracking,
            },
        );
        assert!(replaced.is_none(), "a physical shard holds each range once");
    }

    fn release<G: Ground>(&mut self, ground: &G, keys: &KeyRange) {
        let released: Vec<KeyRange> = self
            .ranges
            .values()
            .map(|holding| holding.keys.clone())
            .filter(|held| held.begin() < keys.end() && keys.begin() < held.end())
            .collect();
        released.into_iter().for_each(|held| {
            let replaced = self.ranges.remove(held.begin());
            let before = (held.begin() < keys.begin()).then(|| span(held.begin(), keys.begin()));
            let after = (keys.end() < held.end()).then(|| span(keys.end(), held.end()));
            before
                .into_iter()
                .chain(after)
                .for_each(|rest| self.hold(ground, rest));
            drop(replaced);
        });
    }
}

pub trait Ground: Host + Meter {
    fn physical_tuning(&self) -> &PhysicalTuning;
    fn random_bits(&self) -> u64;
}

pub struct PhysicalShards<G: Ground> {
    ground: G,
    shards: BTreeMap<u64, PhysicalShard>,
    places: Partition<u64>,
    owned: BTreeMap<Team, BTreeSet<u64>>,
    transition: Transition,
}

impl<G: Ground> PhysicalShards<G> {
    pub fn new(ground: G, since: f64) -> Self {
        Self {
            ground,
            shards: BTreeMap::new(),
            places: Partition::new(&whole(), NOWHERE),
            owned: BTreeMap::new(),
            transition: Transition::Unneeded { since },
        }
    }

    pub fn contains(&self, shard: u64) -> bool {
        self.shards.contains_key(&shard)
    }

    pub fn fresh_id(&self) -> u64 {
        let mut id = self.ground.random_bits();
        while [NOWHERE, ANONYMOUS].contains(&id) {
            id = self.ground.random_bits();
        }
        id
    }

    pub fn reusable(&self, team: &Team, metrics: &Metrics, excluded: &[u64]) -> Option<u64> {
        let available: Vec<u64> = self
            .owned
            .get(team)
            .into_iter()
            .flatten()
            .copied()
            .filter(|shard| !excluded.contains(shard) && self.has_room(*shard, metrics))
            .collect();
        (!available.is_empty())
            .then(|| available[self.ground.between(0..available.len() as i64) as usize])
    }

    pub fn counterpart(&self, shard: u64, metrics: &Metrics) -> Counterpart {
        let known = self.shards.get(&shard);
        let remote =
            known.and_then(|known| known.teams.iter().find(|team| team.side() == Side::Remote));
        match (known, remote) {
            (Some(_), _) if !self.has_room(shard, metrics) => Counterpart::Unavailable,
            (_, Some(team)) => Counterpart::Paired(Rc::from(team.servers())),
            _ => Counterpart::Unpaired,
        }
    }

    pub fn restore(&mut self, keys: &KeyRange, teams: &[Team], shard: u64) {
        match shard {
            ANONYMOUS => self.begin_transition(),
            _ => self.claim(shard, teams, Metrics::default()),
        }
        self.place(keys, shard);
    }

    pub fn move_in(&mut self, keys: &KeyRange, teams: &[Team], shard: u64, metrics: Metrics) {
        if shard != ANONYMOUS {
            self.claim(shard, teams, metrics);
        }
        let left = self.residences(keys);
        let part = metrics * (1.0 / left.len() as f64);
        left.into_iter()
            .filter(|shard| *shard != ANONYMOUS)
            .for_each(|shard| {
                let shard = self.shard_mut(shard);
                shard.metrics = shard.metrics - part;
            });
        self.place(keys, shard);
    }

    pub fn register(&mut self, change: &Change) -> Residence {
        let delta = match change.novelty {
            Novelty::New => change.new,
            Novelty::Known => change.new - change.old,
        };
        let homes = self.residences(change.keys);
        let part = delta * (1.0 / homes.len() as f64);
        homes
            .iter()
            .filter(|shard| **shard != ANONYMOUS)
            .for_each(|shard| {
                let shard = self.shard_mut(*shard);
                shard.metrics = shard.metrics + part;
            });
        let now = self.ground.now();
        let wait = self.ground.physical_tuning().transition_time;
        let anonymous = homes.iter().all(|shard| *shard == ANONYMOUS);
        match self.transition {
            Transition::Underway { since } if now - since > wait && anonymous => {
                self.transition = Transition::Underway { since: now };
                self.ground.report(
                    Event::info(c"PhysicalShardTiggerTransitionMove")
                        .unnamed()
                        .detail(c"KeyRange", change.keys)
                        .detail(c"TransitionCoolDownTime", wait),
                );
                Residence::MustLeave
            }
            _ => self.crowding(change.keys, &homes),
        }
    }

    pub fn clean_up(&mut self) {
        let used: BTreeSet<u64> = self
            .places
            .segments()
            .map(|segment| *segment.value)
            .collect();
        self.shards.retain(|shard, _| used.contains(shard));
        let shards = &self.shards;
        self.owned.retain(|_, owned| {
            owned.retain(|shard| shards.contains_key(shard));
            !owned.is_empty()
        });
    }

    pub fn log(&self) {
        self.shards.iter().for_each(|(id, shard)| {
            self.ground.report(
                Event::info(c"PhysicalShardStatus")
                    .unnamed()
                    .detail(c"PhysicalShardID", id.to_string())
                    .detail(c"TotalBytes", shard.metrics.bytes),
            );
        });
        let mut stored: BTreeMap<Id, BTreeSet<u64>> = BTreeMap::new();
        self.owned.iter().for_each(|(team, owned)| {
            let event =
                Event::info(c"TeamPhysicalShardStatus").detail(c"Team", describe(team.servers()));
            let total = self.stored_bytes(owned);
            let event = event
                .unnamed()
                .detail(c"TotalBytes", total)
                .detail(c"NumPhysicalShards", owned.len());
            self.ground.report(self.with_extremes(event, owned));
            team.servers().iter().for_each(|server| {
                stored.entry(*server).or_default().extend(owned);
            });
        });
        stored.iter().for_each(|(server, owned)| {
            let event = Event::info(c"ServerPhysicalShardStatus")
                .unnamed()
                .detail(c"Server", *server)
                .detail(c"NumPhysicalShards", owned.len())
                .detail(c"TotalBytes", self.stored_bytes(owned));
            self.ground.report(self.with_extremes(event, owned));
        });
    }

    fn sizes(&self, owned: &BTreeSet<u64>) -> impl Iterator<Item = (i64, u64)> {
        owned.iter().map(|id| (self.shards[id].metrics.bytes, *id))
    }

    fn stored_bytes(&self, owned: &BTreeSet<u64>) -> i64 {
        self.sizes(owned).map(|(bytes, _)| bytes).sum()
    }

    fn with_extremes(&self, event: Event, owned: &BTreeSet<u64>) -> Event {
        let sizes = || self.sizes(owned);
        let largest = sizes().fold((-1, 0), |largest, size| match size.0 > largest.0 {
            true => size,
            false => largest,
        });
        let smallest = sizes().fold((UNLIMITED, 0), |smallest, size| match size.0 < smallest.0 {
            true => size,
            false => smallest,
        });
        event
            .detail(c"MaxPhysicalShard", format!("{}:{}", largest.1, largest.0))
            .detail(
                c"MinPhysicalShard",
                format!("{}:{}", smallest.1, smallest.0),
            )
    }

    fn begin_transition(&mut self) {
        if let Transition::Unneeded { since } = self.transition {
            self.transition = Transition::Underway { since };
            self.ground
                .report(Event::info(c"PhysicalShardSetTransitionCheck").unnamed());
        }
    }

    fn claim(&mut self, shard: u64, teams: &[Team], metrics: Metrics) {
        assert!(teams.len() <= 2, "a physical shard has one team per region");
        teams.iter().for_each(|team| {
            self.owned.entry(team.clone()).or_default().insert(shard);
        });
        let claimed = self
            .shards
            .entry(shard)
            .and_modify(|known| known.metrics = known.metrics + metrics)
            .or_insert_with(|| PhysicalShard {
                metrics,
                teams: teams.to_vec(),
                ranges: BTreeMap::new(),
            });
        assert_eq!(claimed.teams, teams, "a physical shard keeps its teams");
    }

    fn place(&mut self, keys: &KeyRange, shard: u64) {
        assert_ne!(shard, NOWHERE, "a range is placed somewhere");
        let left: Vec<u64> = self
            .places
            .intersecting(keys)
            .map(|segment| *segment.value)
            .filter(|shard| *shard != NOWHERE)
            .collect();
        left.into_iter().for_each(|shard| {
            self.shards
                .get_mut(&shard)
                .expect("a range is held by a known physical shard")
                .release(&self.ground, keys);
        });
        self.places.assign(keys, shard);
        self.shards
            .get_mut(&shard)
            .expect("a range is held by a known physical shard")
            .hold(&self.ground, keys.clone());
        self.check();
    }

    fn check(&self) {
        if self.ground.setting() == Setting::Simulated {
            let placed = self
                .places
                .segments()
                .filter(|segment| *segment.value != NOWHERE)
                .inspect(|segment| {
                    let holding = self.shards[segment.value].ranges.get(segment.begin);
                    assert!(
                        holding.is_some_and(|holding| holding.keys == segment.range()),
                        "a placed range is held"
                    );
                })
                .count();
            let held: usize = self.shards.values().map(|shard| shard.ranges.len()).sum();
            assert_eq!(placed, held, "a held range is placed");
        }
    }

    fn residences(&self, keys: &KeyRange) -> BTreeSet<u64> {
        self.places
            .intersecting(keys)
            .map(|segment| *segment.value)
            .collect()
    }

    fn crowding(&self, keys: &KeyRange, homes: &BTreeSet<u64>) -> Residence {
        let crowded = homes.iter().any(|shard| {
            *shard != ANONYMOUS
                && !self.has_room(*shard, &Metrics::default())
                && self.shards[shard]
                    .ranges
                    .values()
                    .any(|holding| !covers(keys, &holding.keys))
        });
        match crowded {
            true => Residence::MustLeave,
            false => Residence::Stays,
        }
    }

    fn has_room(&self, shard: u64, metrics: &Metrics) -> bool {
        let known = self
            .shards
            .get(&shard)
            .expect("an owned physical shard is known");
        known.metrics.bytes + metrics.bytes <= self.ground.physical_tuning().largest_shard
    }

    fn shard_mut(&mut self, shard: u64) -> &mut PhysicalShard {
        self.shards
            .get_mut(&shard)
            .expect("a range is held by a known physical shard")
    }
}

async fn follow<G: Ground>(ground: G, keys: KeyRange) -> Result<(), Fault> {
    let gauge: Gauge = Dial::showing(None);
    let mut survey = Survey::new(&ground, &keys, &gauge);
    ground.pause(0.0, Priority::DATA_DISTRIBUTION).await?;
    loop {
        let watch = survey.watch();
        let measurement = survey.next(&watch.bounds).await?;
        gauge.set(measurement);
    }
}
