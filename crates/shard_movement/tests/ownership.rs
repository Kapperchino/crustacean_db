mod dice;

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_shard_movement::{
    identity::Id,
    ownership::{Ownership, Tenure},
    partition::{covers, span},
    team::{Side, Team},
};
use dice::Dice;

const KEYS: u8 = 24;
const SERVERS: u64 = 7;

#[derive(Clone, Default, PartialEq, Eq, Debug)]
struct Holding {
    owners: BTreeSet<Team>,
    previous: BTreeSet<Team>,
}

struct Model(Vec<(KeyRange, Holding)>);

fn whole() -> KeyRange {
    KeyRange::new(Bytes::new(), Bytes::from_static(&[KEYS])).expect("the ends are ordered")
}

impl Model {
    fn divided_at(&self, keys: &[&Bytes]) -> Vec<(KeyRange, Holding)> {
        keys.iter().fold(self.0.clone(), |shards, key| {
            shards
                .into_iter()
                .flat_map(|(range, holding)| {
                    [range.until(key), range.since(key)]
                        .into_iter()
                        .filter(|part| !part.is_empty())
                        .map(move |part| (part, holding.clone()))
                })
                .collect()
        })
    }

    fn define(&mut self, shard: &KeyRange) {
        let (inside, outside): (Vec<_>, Vec<_>) = self
            .divided_at(&[shard.begin(), shard.end()])
            .into_iter()
            .partition(|(range, _)| covers(shard, range));
        let joined = inside
            .into_iter()
            .fold(Holding::default(), |joined, (_, holding)| Holding {
                owners: &joined.owners | &holding.owners,
                previous: &joined.previous | &holding.previous,
            });
        self.0 = outside;
        self.0.push((shard.clone(), joined));
        self.0
            .sort_by(|left, right| left.0.begin().cmp(right.0.begin()));
    }

    fn reassign(&mut self, moved: &KeyRange, destinations: &BTreeSet<Team>) {
        self.0
            .iter_mut()
            .filter(|(range, _)| range.begin() < moved.end() && moved.begin() < range.end())
            .for_each(|(range, holding)| {
                holding.previous = &holding.previous | &holding.owners;
                holding.owners = match covers(moved, range) {
                    true => destinations.clone(),
                    false => &holding.owners | destinations,
                };
            });
    }

    fn settle(&mut self, moved: &KeyRange) {
        self.0
            .iter_mut()
            .filter(|(range, _)| covers(moved, range))
            .for_each(|(_, holding)| holding.previous.clear());
    }

    fn shards_of(&self, team: &Team) -> Vec<KeyRange> {
        self.0
            .iter()
            .filter(|(_, holding)| holding.owners.contains(team))
            .map(|(range, _)| range.clone())
            .collect()
    }

    fn burdens(&self) -> BTreeMap<Id, usize> {
        self.0
            .iter()
            .flat_map(|(_, holding)| &holding.owners)
            .flat_map(|team| team.servers())
            .fold(BTreeMap::new(), |mut burdens, server| {
                *burdens.entry(*server).or_default() += 1;
                burdens
            })
    }

    fn teams(&self) -> BTreeSet<Team> {
        self.0
            .iter()
            .flat_map(|(_, holding)| &holding.owners)
            .cloned()
            .collect()
    }
}

impl From<&Tenure> for Holding {
    fn from(tenure: &Tenure) -> Self {
        Self {
            owners: tenure.owners.iter().cloned().collect(),
            previous: tenure.previous.iter().cloned().collect(),
        }
    }
}

fn random_range(dice: &Dice) -> KeyRange {
    let first = dice.below(u64::from(KEYS)) as u8;
    let last = first + 1 + dice.below(u64::from(KEYS - first)) as u8;
    let begin = match first {
        0 => Bytes::new(),
        _ => Bytes::copy_from_slice(&[first]),
    };
    span(&begin, &Bytes::copy_from_slice(&[last]))
}

fn random_team(dice: &Dice) -> Team {
    let servers: BTreeSet<Id> = (0..2).map(|_| Id([dice.below(SERVERS), 1])).collect();
    let side = match dice.one_in(3) {
        true => Side::Remote,
        false => Side::Primary,
    };
    Team::new(&servers.into_iter().collect::<Vec<_>>(), side)
}

fn random_teams(dice: &Dice) -> BTreeSet<Team> {
    (0..=dice.below(2)).map(|_| random_team(dice)).collect()
}

fn compare(ownership: &Ownership, model: &Model) {
    let actual: Vec<(KeyRange, Holding)> = ownership
        .segments()
        .map(|segment| (segment.range(), Holding::from(segment.value)))
        .collect();
    assert_eq!(actual, model.0);
    assert_eq!(ownership.len(), model.0.len());
    assert_eq!(ownership.flaw(), None);
    model.teams().iter().for_each(|team| {
        let shards = model.shards_of(team);
        assert_eq!(ownership.shard_count(team), shards.len());
        assert_eq!(ownership.shards_of(team).collect::<Vec<_>>(), shards);
    });
    let burdens = model.burdens();
    (0..SERVERS).map(|server| Id([server, 1])).for_each(|id| {
        assert_eq!(ownership.burden(id), burdens.get(&id).copied().unwrap_or(0));
    });
}

#[test]
fn ownership_follows_its_definition() {
    (1..=60).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let mut ownership = Ownership::new(&whole());
        let mut model = Model(vec![(whole(), Holding::default())]);
        (0..150).for_each(|_| {
            let range = random_range(&dice);
            match dice.below(4) {
                0 => {
                    ownership.define(&range);
                    model.define(&range);
                }
                1 | 2 => {
                    let teams = random_teams(&dice);
                    let listed: Vec<Team> = teams.iter().cloned().collect();
                    ownership.reassign(&range, &listed);
                    model.reassign(&range, &teams);
                }
                _ => {
                    ownership.settle(&range);
                    model.settle(&range);
                }
            }
            compare(&ownership, &model);
        });
    });
}

#[test]
fn a_replaced_shard_keeps_only_the_named_teams() {
    let [old, new] = [3, 4].map(|id| Team::new(&[Id([id, 1])], Side::Primary));
    let mut ownership = Ownership::new(&whole());
    ownership.reassign(&whole(), std::slice::from_ref(&old));
    ownership.replace(
        &whole(),
        std::slice::from_ref(&old),
        std::slice::from_ref(&new),
    );
    let tenure = ownership.tenure(&Bytes::new());
    assert_eq!(tenure.owners, std::slice::from_ref(&new));
    assert_eq!(tenure.previous, std::slice::from_ref(&old));
    assert_eq!(
        (ownership.shard_count(&old), ownership.shard_count(&new)),
        (0, 1)
    );
    assert_eq!(
        ownership.source_servers(&Bytes::new()),
        BTreeSet::from([Id([3, 1])])
    );
}

#[test]
fn a_failed_server_leaves_every_team_of_the_range() {
    let team = Team::new(&[Id([1, 1]), Id([2, 1])], Side::Primary);
    let mut ownership = Ownership::new(&whole());
    ownership.reassign(&whole(), std::slice::from_ref(&team));
    ownership.settle(&whole());
    ownership.forget_server(&whole(), Id([1, 1]));
    let remaining = Team::new(&[Id([2, 1])], Side::Primary);
    assert_eq!(
        ownership.tenure(&Bytes::new()).owners,
        std::slice::from_ref(&remaining)
    );
    assert_eq!(
        (
            ownership.shard_count(&team),
            ownership.shard_count(&remaining)
        ),
        (0, 1)
    );
    assert_eq!(
        (ownership.burden(Id([1, 1])), ownership.burden(Id([2, 1]))),
        (0, 1)
    );
    assert_eq!(ownership.flaw(), None);
}
