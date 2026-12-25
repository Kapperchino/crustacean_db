use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_blob::lineage::{Ancestor, GranuleId, Lineage, Moment, Placement, Record, Walk};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};

use crate::granule::Dice;

const KEYS: usize = 12;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Cells {
    first: usize,
    end: usize,
}

impl Cells {
    fn touches(&self, other: &Self) -> bool {
        self.first < other.end && other.first < self.end
    }
}

#[derive(Clone, Debug)]
struct Life {
    id: u64,
    cells: Cells,
    since: i64,
    until: Option<i64>,
    parents: Vec<usize>,
}

struct World {
    lives: Vec<Life>,
    now: i64,
}

fn boundary(cell: usize) -> Bytes {
    Bytes::from(vec![b'a' + cell as u8])
}

fn range(cells: Cells) -> KeyRange {
    KeyRange::new(boundary(cells.first), boundary(cells.end)).unwrap()
}

impl World {
    fn grown(dice: &Dice) -> Self {
        let first = Life {
            id: 1,
            cells: Cells {
                first: 0,
                end: KEYS,
            },
            since: 10,
            until: None,
            parents: Vec::new(),
        };
        let mut world = Self {
            lives: vec![first],
            now: 10,
        };
        (0..dice.below(14)).for_each(|_| world.reshape(dice));
        world
    }

    fn active(&self) -> Vec<usize> {
        let mut active: Vec<usize> = (0..self.lives.len())
            .filter(|index| self.lives[*index].until.is_none())
            .collect();
        active.sort_by_key(|index| self.lives[*index].cells.first);
        active
    }

    fn reshape(&mut self, dice: &Dice) {
        let active = self.active();
        let from = dice.below(active.len());
        let count = 1 + dice.below((active.len() - from).min(3));
        let parents = &active[from..from + count];
        self.now += 1 + dice.below(10) as i64;
        let cells = Cells {
            first: self.lives[parents[0]].cells.first,
            end: self.lives[parents[count - 1]].cells.end,
        };
        let children = match count {
            1 => split(cells, dice),
            _ => vec![cells],
        };
        parents
            .iter()
            .for_each(|parent| self.lives[*parent].until = Some(self.now));
        children.into_iter().for_each(|cells| {
            self.lives.push(Life {
                id: self.lives.len() as u64 + 1,
                cells,
                since: self.now,
                until: None,
                parents: parents.to_vec(),
            });
        });
    }

    fn record(&self, index: usize) -> Record {
        let life = &self.lives[index];
        let parents: Vec<&Life> = life
            .parents
            .iter()
            .map(|parent| &self.lives[*parent])
            .collect();
        let boundaries: Vec<Bytes> = parents
            .first()
            .map(|first| boundary(first.cells.first))
            .into_iter()
            .chain(parents.iter().map(|parent| boundary(parent.cells.end)))
            .collect();
        let versions: Vec<Version> = parents.iter().map(|parent| Version(parent.since)).collect();
        Record::new(GranuleId([life.id, 0]), born(life), &boundaries, &versions).unwrap()
    }

    fn persisted(&self) -> BTreeMap<(Bytes, Bytes, i64), usize> {
        self.lives
            .iter()
            .enumerate()
            .map(|(index, life)| (address(&born(life)), index))
            .collect()
    }

    fn alive(&self, cells: Cells, version: i64) -> Vec<u64> {
        let mut alive: Vec<&Life> = self
            .lives
            .iter()
            .filter(|life| life.cells.touches(&cells) && life.since <= version)
            .filter(|life| life.until.is_none_or(|until| until > version))
            .collect();
        alive.sort_by_key(|life| life.cells.first);
        alive.iter().map(|life| life.id).collect()
    }
}

fn split(cells: Cells, dice: &Dice) -> Vec<Cells> {
    let mut ends: Vec<usize> = (cells.first + 1..cells.end)
        .filter(|_| dice.below(3) == 0)
        .chain([cells.end])
        .collect();
    ends.dedup();
    let firsts = std::iter::once(cells.first).chain(ends.clone());
    firsts
        .zip(ends.iter().copied())
        .map(|(first, end)| Cells { first, end })
        .collect()
}

fn born(life: &Life) -> Ancestor {
    Ancestor {
        range: range(life.cells),
        since: Version(life.since),
    }
}

fn address(born: &Ancestor) -> (Bytes, Bytes, i64) {
    (
        born.range.begin().clone(),
        born.range.end().clone(),
        born.since.0,
    )
}

type Persisted = BTreeMap<(Bytes, Bytes, i64), usize>;

enum Loading {
    Walking(Box<Walk>),
    Loaded,
}

impl Loading {
    fn step(self, world: &World, persisted: &Persisted, lineage: &mut Lineage<()>) -> Self {
        match self {
            Self::Loaded => Self::Loaded,
            Self::Walking(mut walk) => match walk.wanted(lineage).cloned() {
                Some(ancestor) => {
                    let parent = persisted
                        .get(&address(&ancestor))
                        .map(|index| world.record(*index));
                    walk.supply(parent).unwrap();
                    Self::Walking(walk)
                }
                None => match walk.place_next(lineage) {
                    Some(_) => Self::Walking(walk),
                    None => Self::Loaded,
                },
            },
        }
    }
}

fn load(world: &World, persisted: &Persisted, dice: &Dice, lineage: &mut Lineage<()>) {
    let mut loading: Vec<Loading> = world
        .active()
        .into_iter()
        .map(|index| Loading::Walking(Box::new(Walk::from_active(world.record(index)))))
        .collect();
    while loading
        .iter()
        .any(|loading| matches!(loading, Loading::Walking(_)))
    {
        let chosen = dice.below(loading.len());
        let taken = std::mem::replace(&mut loading[chosen], Loading::Loaded);
        loading[chosen] = taken.step(world, persisted, lineage);
    }
}

fn visited(
    world: &World,
    lineage: &Lineage<()>,
    active: usize,
    version: i64,
) -> Result<Vec<u64>, ErrorCode> {
    let life = &world.lives[active];
    let moment = Moment {
        granule_since: Version(life.since),
        read: Version(version),
    };
    lineage
        .visit(&range(life.cells), moment)
        .covering
        .map(|covering| covering.iter().map(|past| past.id.0[0]).collect())
}

#[test]
fn complete_history_answers_every_past_version() {
    (0..1_500).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let world = World::grown(&dice);
        let mut lineage = Lineage::default();
        load(&world, &world.persisted(), &dice, &mut lineage);
        world.active().into_iter().for_each(|active| {
            let life = &world.lives[active];
            (10..life.since).for_each(|version| {
                assert_eq!(
                    visited(&world, &lineage, active, version),
                    Ok(world.alive(life.cells, version)),
                    "seed {seed}, granule {}, version {version}",
                    life.id
                );
            });
            assert_eq!(
                visited(&world, &lineage, active, 9),
                Err(ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD)
            );
        });
    });
}

#[test]
fn purged_history_is_too_old_and_never_wrong() {
    (0..1_500).for_each(|seed| {
        let dice = Dice::seeded(seed + 10_000);
        let world = World::grown(&dice);
        let purged = 10 + dice.below(60) as i64;
        let mut persisted = world.persisted();
        persisted.retain(|_, index| world.lives[*index].until.is_none_or(|until| until > purged));
        let mut lineage = Lineage::default();
        load(&world, &persisted, &dice, &mut lineage);
        world.active().into_iter().for_each(|active| {
            let life = &world.lives[active];
            (10..life.since).for_each(|version| {
                let expected = match version >= purged {
                    true => Ok(world.alive(life.cells, version)),
                    false => Err(ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD),
                };
                let actual = visited(&world, &lineage, active, version);
                assert!(
                    actual == expected || (version < purged && actual.is_ok()),
                    "seed {seed}, granule {}, version {version}: {actual:?}",
                    life.id
                );
                actual
                    .into_iter()
                    .for_each(|ids| assert_eq!(ids, world.alive(life.cells, version)));
            });
        });
    });
}

#[test]
fn loading_twice_adds_nothing() {
    let dice = Dice::seeded(7);
    let world = World::grown(&dice);
    let persisted = world.persisted();
    let mut lineage = Lineage::default();
    load(&world, &persisted, &dice, &mut lineage);
    world.active().into_iter().for_each(|active| {
        let mut walk = Walk::from_active(world.record(active));
        while let Some(ancestor) = walk.wanted(&lineage).cloned() {
            let parent = persisted.get(&address(&ancestor));
            walk.supply(parent.map(|index| world.record(*index)))
                .unwrap();
        }
        let mut placements = std::iter::from_fn(|| walk.place_next(&mut lineage));
        assert!(placements.all(|placement| placement == Placement::Skipped));
    });
}

#[test]
fn records_need_one_boundary_more_than_parents() {
    let ancestor = Ancestor {
        range: range(Cells { first: 0, end: 2 }),
        since: Version(5),
    };
    let record = |boundaries: &[Bytes], versions: &[Version]| {
        Record::new(GranuleId([1, 1]), ancestor.clone(), boundaries, versions)
    };
    assert!(record(&[], &[]).is_ok());
    assert!(record(&[boundary(0), boundary(2)], &[Version(1)]).is_ok());
    assert!(record(&[boundary(0)], &[Version(1)]).is_err());
}
