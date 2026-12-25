use std::collections::{BTreeMap, BTreeSet, HashMap};

use bytes::Bytes;
use crustacean_core::key::KeyRange;

use crate::{
    identity::Id,
    partition::{Partition, Segment, covers, span},
    team::Team,
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Tenure {
    pub owners: Vec<Team>,
    pub previous: Vec<Team>,
}

impl Tenure {
    fn joined(&self, other: &Self) -> Self {
        Self {
            owners: united(&self.owners, &other.owners),
            previous: united(&self.previous, &other.previous),
        }
    }

    fn sources(&self) -> &[Team] {
        match self.previous.is_empty() {
            true => &self.owners,
            false => &self.previous,
        }
    }
}

fn united(left: &[Team], right: &[Team]) -> Vec<Team> {
    let mut teams = [left, right].concat();
    teams.sort();
    teams.dedup();
    teams
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Flaw {
    Stray { team: Team, shard: KeyRange },
    Missing { team: Team, shard: KeyRange },
}

pub struct Ownership {
    shards: Partition<Tenure>,
    held: HashMap<Team, BTreeMap<Bytes, Bytes>>,
    burdens: HashMap<Id, usize>,
}

impl Ownership {
    pub fn new(whole: &KeyRange) -> Self {
        Self {
            shards: Partition::new(whole, Tenure::default()),
            held: HashMap::new(),
            burdens: HashMap::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.shards.len()
    }

    pub fn is_empty(&self) -> bool {
        self.shards.is_empty()
    }

    pub fn segments(&self) -> impl Iterator<Item = Segment<'_, Tenure>> {
        self.shards.segments()
    }

    pub fn intersecting(&self, range: &KeyRange) -> impl Iterator<Item = Segment<'_, Tenure>> {
        self.shards.intersecting(range)
    }

    pub fn containing(&self, key: &Bytes) -> Segment<'_, Tenure> {
        self.shards.containing(key)
    }

    pub fn tenure(&self, key: &Bytes) -> &Tenure {
        self.containing(key).value
    }

    pub fn source_servers(&self, key: &Bytes) -> BTreeSet<Id> {
        self.tenure(key)
            .sources()
            .iter()
            .flat_map(|team| team.servers())
            .copied()
            .collect()
    }

    pub fn shards_of(&self, team: &Team) -> impl Iterator<Item = KeyRange> {
        self.held
            .get(team)
            .into_iter()
            .flatten()
            .map(|(begin, end)| span(begin, end))
    }

    pub fn shard_count(&self, team: &Team) -> usize {
        self.held.get(team).map_or(0, BTreeMap::len)
    }

    pub fn burden(&self, server: Id) -> usize {
        self.burdens.get(&server).copied().unwrap_or(0)
    }

    pub fn define(&mut self, shard: &KeyRange) {
        let replaced = self.snapshot(shard);
        let tenure = replaced
            .iter()
            .fold(Tenure::default(), |joined, (_, tenure)| {
                joined.joined(tenure)
            });
        replaced.iter().for_each(|(range, tenure)| {
            self.release_all(&tenure.owners, range);
        });
        let affected = self.shards.affected(shard);
        self.shards.assign(shard, tenure);
        affected.iter().for_each(|range| {
            let owners = self.tenure(range.begin()).owners.clone();
            self.claim_all(&owners, range);
        });
    }

    pub fn reassign(&mut self, moved: &KeyRange, destinations: &[Team]) {
        self.snapshot(moved)
            .into_iter()
            .for_each(|(range, tenure)| match covers(moved, &range) {
                true => {
                    self.release_all(&tenure.owners, &range);
                    self.claim_all(destinations, &range);
                    *self.shards.value_mut(range.begin()) = Tenure {
                        owners: destinations.to_vec(),
                        previous: united(&tenure.previous, &tenure.owners),
                    };
                }
                false => {
                    self.claim_all(destinations, &range);
                    *self.shards.value_mut(range.begin()) = Tenure {
                        previous: united(&tenure.previous, &tenure.owners),
                        owners: united(&tenure.owners, destinations),
                    };
                }
            });
    }

    pub fn replace(&mut self, shard: &KeyRange, sources: &[Team], destinations: &[Team]) {
        let (range, tenure) = self.snapshot(shard).swap_remove(0);
        assert_eq!(range, *shard, "the replaced range is a whole shard");
        self.release_all(&tenure.owners, shard);
        *self.shards.value_mut(shard.begin()) = Tenure {
            owners: destinations.to_vec(),
            previous: sources.to_vec(),
        };
        self.claim_all(destinations, shard);
    }

    pub fn settle(&mut self, moved: &KeyRange) {
        let settled: Vec<Bytes> = self
            .shards
            .contained(moved)
            .map(|segment| segment.begin.clone())
            .collect();
        settled.iter().for_each(|begin| {
            self.shards.value_mut(begin).previous.clear();
        });
    }

    pub fn forget_server(&mut self, range: &KeyRange, server: Id) {
        self.snapshot(range)
            .into_iter()
            .for_each(|(range, tenure)| {
                let remaining = Tenure {
                    owners: self.reduce_all(tenure.owners, &range, server),
                    previous: self.reduce_all(tenure.previous, &range, server),
                };
                *self.shards.value_mut(range.begin()) = remaining;
            });
    }

    pub fn flaw(&self) -> Option<Flaw> {
        self.stray().or_else(|| self.missing())
    }

    fn stray(&self) -> Option<Flaw> {
        self.held
            .iter()
            .flat_map(|(team, shards)| shards.iter().map(move |shard| (team, shard)))
            .find(|(team, (begin, end))| {
                let segment = self.shards.containing(begin);
                segment.begin != *begin
                    || segment.end != *end
                    || !segment.value.owners.contains(team)
            })
            .map(|(team, (begin, end))| Flaw::Stray {
                team: team.clone(),
                shard: span(begin, end),
            })
    }

    fn missing(&self) -> Option<Flaw> {
        self.shards
            .segments()
            .flat_map(|segment| {
                let shard = segment.range();
                segment
                    .value
                    .owners
                    .iter()
                    .map(move |team| (team, shard.clone()))
            })
            .find(|(team, shard)| {
                !self
                    .held
                    .get(*team)
                    .is_some_and(|shards| shards.contains_key(shard.begin()))
            })
            .map(|(team, shard)| Flaw::Missing {
                team: team.clone(),
                shard,
            })
    }

    fn snapshot(&self, range: &KeyRange) -> Vec<(KeyRange, Tenure)> {
        self.shards
            .intersecting(range)
            .map(|segment| (segment.range(), segment.value.clone()))
            .collect()
    }

    fn reduce_all(&mut self, teams: Vec<Team>, range: &KeyRange, server: Id) -> Vec<Team> {
        teams
            .into_iter()
            .map(|team| match team.without(server) {
                Some(remaining) => {
                    self.release(&team, range);
                    self.claim(&remaining, range);
                    remaining
                }
                None => team,
            })
            .collect()
    }

    fn release_all(&mut self, teams: &[Team], range: &KeyRange) {
        teams.iter().for_each(|team| self.release(team, range));
    }

    fn claim_all(&mut self, teams: &[Team], range: &KeyRange) {
        teams.iter().for_each(|team| self.claim(team, range));
    }

    fn release(&mut self, team: &Team, range: &KeyRange) {
        let released = self
            .held
            .get_mut(team)
            .and_then(|shards| shards.remove(range.begin()));
        if released.is_some() {
            self.drop_idle(team);
            team.servers().iter().for_each(|server| {
                let burden = self.burdens.entry(*server).or_default();
                *burden = burden.saturating_sub(1);
            });
        }
    }

    fn drop_idle(&mut self, team: &Team) {
        if self.shard_count(team) == 0 {
            self.held.remove(team);
        }
    }

    fn claim(&mut self, team: &Team, range: &KeyRange) {
        let shards = self.held.entry(team.clone()).or_default();
        if !shards.contains_key(range.begin()) {
            shards.insert(range.begin().clone(), range.end().clone());
            team.servers().iter().for_each(|server| {
                *self.burdens.entry(*server).or_default() += 1;
            });
        }
    }
}
