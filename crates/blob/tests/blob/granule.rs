use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
};

use bytes::Bytes;
use crustacean_blob::{
    boundary::{Action, Boundary, Change, Mutation, Update, Window},
    container::{Cipher, Filter, Sealed, Unwrapping, Wrapping, Zstd},
};
use crustacean_core::{
    error::ErrorCode,
    interval::Interval,
    key::{KeyRange, successor},
    version::Version,
};

pub struct Dice(Cell<u64>);

impl Dice {
    pub fn seeded(seed: u64) -> Self {
        Self(Cell::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1))
    }

    pub fn below(&self, limit: usize) -> usize {
        let mut state = self.0.get();
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        self.0.set(state);
        ((state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 16) % limit as u64) as usize
    }

    pub fn key(&self) -> Bytes {
        let length = 1 + self.below(3);
        let tail = (0..length).map(|_| [0, b'a', b'b', b'c', 0xff][self.below(5)]);
        std::iter::once(b'k').chain(tail).collect()
    }

    pub fn value(&self) -> Bytes {
        let length = self.below(12);
        (0..length).map(|_| self.below(256) as u8).collect()
    }

    pub fn range(&self) -> KeyRange {
        let (one, other) = (self.key(), self.key());
        KeyRange::new(one.clone().min(other.clone()), one.max(other)).expect("keys are ordered")
    }

    pub fn filter(&self) -> Option<Filter> {
        [None, Some(Filter::Copy), Some(Filter::Zstd)][self.below(3)]
    }

    pub fn window(&self, latest: i64) -> Window {
        let (one, other) = (
            self.below(latest as usize + 3),
            self.below(latest as usize + 3),
        );
        Window {
            since: Version(one.min(other) as i64),
            until: Version(one.max(other) as i64),
        }
    }
}

pub struct Doubling;

impl Zstd for Doubling {
    fn compress(&self, plain: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        Ok(plain.iter().flat_map(|byte| [*byte, !byte]).collect())
    }

    fn expand(&self, packed: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        Ok(packed.iter().step_by(2).copied().collect())
    }
}

pub struct Masking(pub u8);

impl Cipher for Masking {
    fn seal(&self, plain: &[u8]) -> Result<Sealed, ErrorCode> {
        Ok(Sealed {
            header: vec![self.0; 5],
            contents: plain.iter().map(|byte| byte ^ self.0).collect(),
        })
    }

    fn open(&self, header: &[u8], contents: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        (header == [self.0; 5])
            .then(|| contents.iter().map(|byte| byte ^ self.0).collect())
            .ok_or(ErrorCode::INTERNAL_ERROR)
    }
}

pub fn wrapping(filter: Option<Filter>, cipher: Option<&Masking>) -> Wrapping<'_> {
    Wrapping {
        filter,
        zstd: &Doubling,
        cipher: cipher.map(|cipher| cipher as &dyn Cipher),
    }
}

pub fn unwrapping(cipher: Option<&Masking>) -> Unwrapping<'_> {
    Unwrapping {
        zstd: &Doubling,
        cipher: cipher.map(|cipher| cipher as &dyn Cipher),
    }
}

pub struct Written {
    pub version: Version,
    pub key: Bytes,
    pub value: Bytes,
    pub cleared: Option<KeyRange>,
}

impl Written {
    pub fn random(dice: &Dice, version: Version) -> Self {
        let cleared = match dice.below(6) {
            0 => Some(dice.range()).filter(|range| !range.is_empty()),
            1 => Some(KeyRange::single(dice.key())),
            _ => None,
        };
        Self {
            version,
            key: dice.key(),
            value: dice.value(),
            cleared,
        }
    }

    pub fn mutation(&self) -> Mutation<'_> {
        Mutation {
            version: self.version,
            change: match &self.cleared {
                Some(range) => Change::clear(Interval::from(range)),
                None => Change::Set {
                    key: &self.key,
                    value: &self.value,
                },
            },
        }
    }
}

pub fn everything() -> KeyRange {
    KeyRange::starting_with(Bytes::from_static(b"k"))
}

pub fn history(dice: &Dice, count: usize) -> Vec<Written> {
    (0..count)
        .scan(10, |version, _| {
            *version += dice.below(3) as i64;
            Some(Written::random(dice, Version(*version)))
        })
        .collect()
}

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

pub fn replay(mut rows: Rows, range: &KeyRange, window: Window, history: &[Written]) -> Rows {
    history
        .iter()
        .filter(|written| window.contains(written.version))
        .for_each(|written| match &written.cleared {
            Some(cleared) => rows.retain(|key, _| {
                key.as_slice() < cleared.begin().as_ref()
                    || key.as_slice() >= cleared.end().as_ref()
            }),
            None => {
                rows.insert(written.key.to_vec(), written.value.to_vec());
            }
        });
    rows.retain(|key, _| range.contains(&Bytes::copy_from_slice(key)));
    rows
}

#[derive(Default)]
struct Entry<'a> {
    updates: Vec<Update<'a>>,
    cleared: Option<Version>,
}

impl<'a> Entry<'a> {
    fn update(&mut self, update: Update<'a>) {
        match update.action {
            Action::Set(_) => self.set(update),
            Action::Clear => self.clear(update),
        }
    }

    fn set(&mut self, update: Update<'a>) {
        if self
            .updates
            .last()
            .is_none_or(|last| last.version < update.version)
        {
            self.updates.push(update);
        } else {
            *self.updates.last_mut().unwrap() = update;
        }
    }

    fn clear(&mut self, update: Update<'a>) {
        let last = self.updates.last().copied();
        let last_is_set = last.is_some_and(|last| last.action != Action::Clear);
        let same = last.is_some_and(|last| last.version == update.version);
        let clear_before =
            self.updates.len() >= 2 && self.updates[self.updates.len() - 2].action == Action::Clear;
        if last.is_none() || (last_is_set && !same) {
            self.updates.push(update);
        } else if last_is_set && clear_before {
            self.updates.pop();
        } else if last_is_set {
            *self.updates.last_mut().unwrap() = update;
        }
    }
}

struct Upstream<'a>(BTreeMap<&'a [u8], Entry<'a>>);

impl<'a> Upstream<'a> {
    fn boundary(&mut self, key: &'a [u8]) -> &mut Entry<'a> {
        let inherited = self
            .0
            .range(..key)
            .next_back()
            .and_then(|(_, previous)| previous.cleared);
        self.0.entry(key).or_insert_with(|| Entry {
            updates: inherited
                .map(|version| Update {
                    version,
                    action: Action::Clear,
                })
                .into_iter()
                .collect(),
            cleared: inherited,
        })
    }

    fn insert(&mut self, Mutation { version, change }: Mutation<'a>) {
        let clear = Update {
            version,
            action: Action::Clear,
        };
        match change {
            Change::Set { key, value } => self.boundary(key).update(Update {
                version,
                action: Action::Set(value),
            }),
            Change::ClearKey(key) => self.boundary(key).update(clear),
            Change::ClearRange(range) => {
                self.boundary(range.begin());
                self.boundary(range.end());
                self.0
                    .range_mut(range.begin()..range.end())
                    .for_each(|(_, entry)| {
                        entry.cleared = entry.cleared.or(Some(version));
                        if entry
                            .updates
                            .last()
                            .is_none_or(|it| it.action != Action::Clear)
                        {
                            entry.update(clear);
                        }
                    });
            }
        }
    }
}

pub fn upstream_boundaries<'a>(
    range: Interval<'a>,
    mutations: &[Mutation<'a>],
) -> Vec<Boundary<'a>> {
    let mut sorted = Upstream(BTreeMap::from([
        (range.begin(), Entry::default()),
        (range.end(), Entry::default()),
    ]));
    mutations
        .iter()
        .for_each(|mutation| sorted.insert(*mutation));
    sorted
        .0
        .into_iter()
        .map(|(key, entry)| Boundary {
            key,
            updates: entry.updates,
            cleared: entry.cleared,
        })
        .collect()
}

pub fn base(dice: &Dice, count: usize) -> Rows {
    let keys: BTreeSet<Bytes> = (0..count).map(|_| dice.key()).collect();
    keys.iter()
        .map(|key| (key.to_vec(), dice.value().to_vec()))
        .collect()
}

pub fn after(key: &[u8]) -> Bytes {
    successor(key)
}
