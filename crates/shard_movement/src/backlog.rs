use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::{Event, Severity},
    host::Host,
};

use crate::{
    identity::Id,
    partition::{Partition, covers, span},
    relocation::{Agenda, Rank, Relocation},
    tally::Tally,
    urgency::Priorities,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
    Seeking,
    Waiting,
    Gone,
}

pub struct Revision {
    pub disturbed: KeyRange,
    pub seeking: Vec<Relocation>,
    pub freed: Vec<Id>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BacklogFlaw {
    SeekingWithSources,
    SeekingWithWork,
    SeekingUnmapped,
}

pub struct Backlog {
    wanted: Partition<Option<Relocation>>,
    seeking: Agenda,
    waiting: BTreeMap<Id, Agenda>,
    count: i64,
}

impl Backlog {
    pub fn new(whole: &KeyRange) -> Self {
        Self {
            wanted: Partition::new(whole, None),
            seeking: Agenda::default(),
            waiting: BTreeMap::new(),
            count: 0,
        }
    }

    pub fn len(&self) -> i64 {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn is_waiting(&self, server: Id, rank: &Rank) -> bool {
        self.waiting
            .get(&server)
            .is_some_and(|agenda| agenda.contains(rank))
    }

    pub fn request(
        &mut self,
        relocation: Relocation,
        priorities: &Priorities,
        tally: &Tally,
        host: &impl Host,
    ) -> Revision {
        let own = priorities.claims(relocation.urgency);
        let overlapped: Vec<Relocation> = self
            .wanted
            .intersecting(&relocation.keys)
            .filter_map(|segment| segment.value.clone())
            .collect();
        let mut freed = Vec::new();
        let mut merged = relocation;
        for earlier in overlapped {
            match self.place(&earlier) {
                Place::Gone => {}
                place => {
                    merged = merged.inheriting(&earlier, own);
                    if covers(&merged.keys, &earlier.keys) {
                        self.withdraw(&earlier, place);
                    }
                    freed.extend(earlier.sources.iter().copied());
                    self.recount(-1, &earlier, host);
                    tally.finish(&earlier);
                }
            }
        }
        let affected = self.wanted.affected(&merged.keys);
        self.wanted.assign(&merged.keys, Some(merged.clone()));
        let disturbed = span(affected[0].begin(), affected[affected.len() - 1].end());
        let mut replaced = BTreeSet::new();
        let mut seeking = Vec::new();
        for keys in affected {
            let held = self.wanted.value_mut(keys.begin()).clone();
            let updated = held.map(|held| {
                let fresh = held.keys == merged.keys;
                match (held.sources.is_empty(), fresh, self.place(&held)) {
                    (true, true, _) | (true, false, Place::Seeking) => {
                        replaced.extend((!fresh).then(|| held.rank()));
                        let shard = held.within(keys.clone());
                        self.recount(1, &shard, host);
                        tally.begin(&shard);
                        self.seeking.add(shard.clone());
                        seeking.push(shard.clone());
                        shard
                    }
                    _ => {
                        assert!(
                            !held.sources.is_empty(),
                            "a relocation that is not sought has sources"
                        );
                        self.shorten(held, &keys, tally, host)
                    }
                }
            });
            *self.wanted.value_mut(keys.begin()) = updated;
        }
        replaced.iter().for_each(|rank| {
            self.seeking.remove(rank);
        });
        Revision {
            disturbed,
            seeking,
            freed,
        }
    }

    pub fn located(&mut self, relocation: &Relocation) {
        self.seeking
            .remove(&relocation.rank())
            .expect("a located relocation was sought");
        self.wanted
            .assign(&relocation.keys, Some(relocation.clone()));
        relocation.sources.iter().for_each(|server| {
            self.waiting
                .entry(*server)
                .or_default()
                .add(relocation.clone());
        });
    }

    pub fn launched(&mut self, relocation: &Relocation, host: &impl Host) {
        self.recount(-1, relocation, host);
        let rank = relocation.rank();
        relocation.sources.iter().for_each(|server| {
            self.waiting
                .get_mut(server)
                .and_then(|agenda| agenda.remove(&rank))
                .expect("a launched relocation waited for each of its sources");
        });
    }

    pub fn waiting_within(&self, keys: &KeyRange) -> Agenda {
        self.wanted
            .intersecting(keys)
            .filter_map(|segment| segment.value.as_ref())
            .filter(|relocation| {
                relocation
                    .sources
                    .first()
                    .is_some_and(|server| self.is_waiting(*server, &relocation.rank()))
            })
            .cloned()
            .collect()
    }

    pub fn waiting_for(&self, servers: &BTreeSet<Id>, each: usize) -> Agenda {
        servers
            .iter()
            .filter_map(|server| self.waiting.get(server))
            .flat_map(|agenda| agenda.iter().take(each))
            .cloned()
            .collect()
    }

    pub fn flaws(&self) -> impl Iterator<Item = BacklogFlaw> {
        self.seeking.iter().flat_map(|relocation| {
            let mapped = self
                .wanted
                .containing(relocation.keys.begin())
                .value
                .as_ref()
                .is_some_and(|wanted| wanted.rank() == relocation.rank());
            [
                (!relocation.sources.is_empty()).then_some(BacklogFlaw::SeekingWithSources),
                (relocation.work != 0).then_some(BacklogFlaw::SeekingWithWork),
                (!mapped).then_some(BacklogFlaw::SeekingUnmapped),
            ]
            .into_iter()
            .flatten()
        })
    }

    pub fn counted(&self) -> i64 {
        let waiting: BTreeSet<&Rank> = self.waiting.values().flat_map(Agenda::ranks).collect();
        (waiting.len() + self.seeking.len()) as i64
    }

    pub fn wanted_at(&self, key: &Bytes) -> Option<&Relocation> {
        self.wanted.containing(key).value.as_ref()
    }

    fn place(&self, relocation: &Relocation) -> Place {
        let rank = relocation.rank();
        let waits = relocation
            .sources
            .first()
            .is_some_and(|server| self.is_waiting(*server, &rank));
        match (self.seeking.contains(&rank), waits) {
            (true, _) => Place::Seeking,
            (false, true) => Place::Waiting,
            (false, false) => Place::Gone,
        }
    }

    fn withdraw(&mut self, relocation: &Relocation, place: Place) {
        let rank = relocation.rank();
        match place {
            Place::Seeking => {
                self.seeking.remove(&rank);
            }
            Place::Waiting => relocation.sources.iter().for_each(|server| {
                self.waiting.entry(*server).or_default().remove(&rank);
            }),
            Place::Gone => {}
        }
    }

    fn recount(&mut self, change: i64, relocation: &Relocation, host: &impl Host) {
        self.count += change;
        host.mention(
            Event::new(Severity::Verbose, c"QueuedRelocationsChanged"),
            |event| {
                event
                    .unnamed()
                    .detail(c"DataMoveID", relocation.mover)
                    .detail(c"RandomID", relocation.trace)
                    .detail(c"Total", self.count)
            },
        );
    }

    fn shorten(
        &mut self,
        held: Relocation,
        keys: &KeyRange,
        tally: &Tally,
        host: &impl Host,
    ) -> Relocation {
        let rank = held.rank();
        let shard = held.within(keys.clone());
        let moved = shard
            .sources
            .iter()
            .take_while(|server| {
                let agenda = self.waiting.entry(**server).or_default();
                let waited = agenda.remove(&rank).is_some();
                if waited {
                    agenda.add(shard.clone());
                }
                waited
            })
            .count();
        if moved > 0 {
            self.recount(1, &shard, host);
            tally.begin(&shard);
        }
        shard
    }
}
