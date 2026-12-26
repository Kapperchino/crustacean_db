use bytes::Bytes;
use crustacean_core::{
    key::{KeyRange, prefixed, successor},
    selector::{Anchor, KeySelector},
};
use crustacean_runtime::{event::Value, fault::Fault};
use futures::try_join;

use crate::{
    database::{Direction, Isolation, Selection, Transaction},
    identity::Id,
    keyspace::{KEY_SERVERS, SERVER_KEYS},
    partition::span,
    queue::whole,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Boundary {
    pub key: Bytes,
    pub value: Bytes,
}

impl Boundary {
    fn spelled(&self) -> Vec<u8> {
        [&self.key, format!(":{}", self.value.len()).as_bytes()].concat()
    }
}

impl From<&Boundary> for Value {
    fn from(boundary: &Boundary) -> Self {
        Self::Text(boundary.spelled().into())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Rows {
    Complete(Vec<Boundary>),
    Limited(Vec<Boundary>),
}

impl Rows {
    pub fn boundaries(&self) -> &[Boundary] {
        match self {
            Self::Complete(boundaries) | Self::Limited(boundaries) => boundaries,
        }
    }

    pub fn complete(&self) -> &[Boundary] {
        match self {
            Self::Complete(boundaries) => boundaries,
            Self::Limited(_) => panic!("the whole range fits in one read"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Portion {
    pub rows: i32,
    pub bytes: i32,
}

impl Portion {
    pub const FIRST: Self = Self { rows: 2, bytes: -1 };
}

fn beside(key: &Bytes, anchor: Anchor, offset: i32) -> KeySelector {
    KeySelector {
        key: key.clone(),
        anchor,
        offset,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Region {
    pub keys: KeyRange,
    pub value: Bytes,
    pub next: Bytes,
}

pub fn boundaries(regions: &[Region]) -> Vec<Boundary> {
    let last = regions.last().map(|last| Boundary {
        key: last.keys.end().clone(),
        value: last.next.clone(),
    });
    let begins = regions.iter().map(|region| Boundary {
        key: region.keys.begin().clone(),
        value: region.value.clone(),
    });
    begins.chain(last).collect()
}

pub fn spell_boundaries(regions: &[Region]) -> Value {
    let spelled: Vec<Vec<u8>> = boundaries(regions).iter().map(Boundary::spelled).collect();
    Value::Text(spelled.join(&b' ').into())
}

#[derive(Clone, Debug)]
pub struct Surroundings {
    pub before: Option<Boundary>,
    pub at_end: Option<Boundary>,
    pub after: Option<Boundary>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rewrite {
    pub guards: Vec<KeyRange>,
    pub cleared: KeyRange,
    pub boundaries: Vec<Boundary>,
}

impl Rewrite {
    pub fn apply(&self, transaction: &impl Transaction) {
        self.guards
            .iter()
            .for_each(|guard| transaction.guard_reads(guard));
        transaction.clear(&self.cleared);
        self.boundaries.windows(2).for_each(|pair| {
            pair.iter()
                .for_each(|boundary| transaction.set(&boundary.key, &boundary.value));
        });
    }
}

#[derive(Clone, Debug)]
pub struct RegionMap {
    prefix: Bytes,
}

impl RegionMap {
    pub fn under(prefix: Bytes) -> Self {
        Self { prefix }
    }

    pub fn key_servers() -> Self {
        Self {
            prefix: Bytes::from_static(KEY_SERVERS),
        }
    }

    pub fn server_keys(server: Id) -> Self {
        Self {
            prefix: [SERVER_KEYS, &server.encoded(), b"/"].concat().into(),
        }
    }

    pub fn locate(&self, keys: &KeyRange) -> KeyRange {
        keys.prefixed(&self.prefix)
    }

    pub fn place(&self, key: &Bytes) -> Bytes {
        prefixed(&self.prefix, key)
    }

    fn holds(&self, key: &Bytes) -> bool {
        key.starts_with(&self.prefix)
    }

    fn stripped(&self, key: &Bytes) -> Bytes {
        key.slice(self.prefix.len()..)
    }

    pub fn regions(&self, keys: &KeyRange, rows: &Rows) -> Vec<Region> {
        let located = self.locate(keys);
        let boundaries = rows.boundaries();
        let first = boundaries
            .first()
            .filter(|first| self.holds(&first.key) && first.key <= *located.begin())
            .map(|first| first.value.clone())
            .unwrap_or_default();
        let inner = boundaries
            .iter()
            .filter(|row| *located.begin() < row.key && row.key < *located.end())
            .map(|row| Boundary {
                key: self.stripped(&row.key),
                value: row.value.clone(),
            });
        let mut points = vec![Boundary {
            key: keys.begin().clone(),
            value: first,
        }];
        points.extend(inner);
        let reached = boundaries.last().filter(|last| last.key >= *located.end());
        let end = match (rows, reached) {
            (Rows::Limited(_), None) => None,
            (_, Some(last)) if self.holds(&last.key) && last.key > *located.end() => {
                points.last().map(|last| last.value.clone())
            }
            _ => Some(
                boundaries
                    .last()
                    .map(|last| last.value.clone())
                    .unwrap_or_default(),
            ),
        };
        points.extend(end.map(|value| Boundary {
            key: keys.end().clone(),
            value,
        }));
        points
            .windows(2)
            .map(|pair| Region {
                keys: span(&pair[0].key, &pair[1].key),
                value: pair[0].value.clone(),
                next: pair[1].value.clone(),
            })
            .collect()
    }

    pub async fn read(
        &self,
        transaction: &impl Transaction,
        keys: &KeyRange,
        portion: Portion,
    ) -> Result<Vec<Region>, Fault> {
        let located = self.locate(keys);
        let rows = transaction.select(&Selection {
            begin: beside(located.begin(), Anchor::AfterKey, 0),
            end: beside(located.end(), Anchor::AfterKey, 1),
            rows: Some(portion.rows),
            bytes: Some(portion.bytes),
            isolation: Isolation::Serializable,
            direction: Direction::Forward,
        });
        Ok(self.regions(keys, &rows.await?))
    }

    pub async fn assign(
        self,
        transaction: impl Transaction,
        keys: KeyRange,
        whole: KeyRange,
        pieces: Vec<Boundary>,
    ) -> Result<Rewrite, Fault> {
        let rewrite = self.plan(&transaction, &keys, &whole, &pieces).await?;
        rewrite.apply(&transaction);
        Ok(rewrite)
    }

    pub async fn plan(
        &self,
        transaction: &impl Transaction,
        keys: &KeyRange,
        whole: &KeyRange,
        pieces: &[Boundary],
    ) -> Result<Rewrite, Fault> {
        let located = self.locate(keys);
        let around = |begin, end, rows| {
            transaction.select(&Selection {
                begin,
                end,
                rows: Some(rows),
                bytes: None,
                isolation: Isolation::Snapshot,
                direction: Direction::Forward,
            })
        };
        let before = around(
            beside(located.begin(), Anchor::BeforeKey, 0),
            beside(located.begin(), Anchor::BeforeKey, 1),
            1,
        );
        let after = around(
            beside(located.end(), Anchor::AfterKey, 0),
            beside(located.end(), Anchor::AfterKey, 2),
            2,
        );
        let (before, after) = try_join!(before, after)?;
        let around = self.surroundings(keys, &before, &after);
        Ok(self.rewrite(keys, whole, pieces, &around))
    }

    pub async fn overwrite(
        &self,
        transaction: &impl Transaction,
        keys: &KeyRange,
        value: &Bytes,
    ) -> Result<(), Fault> {
        let located = self.locate(keys);
        let rows = transaction.select(&Selection {
            begin: beside(located.end(), Anchor::AfterKey, 0),
            end: beside(located.end(), Anchor::AfterKey, 1),
            rows: Some(1),
            bytes: None,
            isolation: Isolation::Snapshot,
            direction: Direction::Forward,
        });
        let rows = rows.await?;
        let old = rows.boundaries().first().filter(|row| self.holds(&row.key));
        let guarded = old.map_or(&self.prefix, |old| &old.key);
        transaction.guard_reads(&span(guarded, &successor(located.end())));
        transaction.clear(&located);
        transaction.set(located.begin(), value);
        let after = old.map(|old| old.value.clone()).unwrap_or_default();
        transaction.set(located.end(), &after);
        Ok(())
    }

    pub fn replace(&self, transaction: &impl Transaction, region: &Region, value: &Bytes) {
        transaction.set(&self.place(region.keys.begin()), value);
        transaction.set(&self.place(region.keys.end()), &region.next);
    }

    pub fn surroundings(&self, keys: &KeyRange, before: &Rows, after: &Rows) -> Surroundings {
        let end = self.place(keys.end());
        let held = |row: &&Boundary| self.holds(&row.key);
        let (at_end, following) = match after.boundaries() {
            [] => (None, None),
            [only] if only.key <= end => (Some(only), None),
            [only] => (None, Some(only)),
            [first, .., last] => (Some(first).filter(|first| first.key <= end), Some(last)),
        };
        Surroundings {
            before: before.boundaries().first().filter(held).cloned(),
            at_end: at_end.filter(held).cloned(),
            after: following.filter(held).cloned(),
        }
    }

    pub fn rewrite(
        &self,
        keys: &KeyRange,
        whole: &KeyRange,
        pieces: &[Boundary],
        around: &Surroundings,
    ) -> Rewrite {
        let (located, limit) = (self.locate(keys), self.locate(whole));
        let value_of = |boundary: &Option<Boundary>| {
            let value = boundary.as_ref().map(|boundary| boundary.value.clone());
            value.unwrap_or_default()
        };
        let key_of = |boundary: &Option<Boundary>| {
            let key = boundary.as_ref().map(|boundary| boundary.key.clone());
            key.unwrap_or_else(|| self.prefix.clone())
        };
        let mut boundaries: Vec<Boundary> = Vec::with_capacity(pieces.len() + 1);
        pieces.iter().for_each(|piece| {
            if boundaries.last().map(|last| &last.value) != Some(&piece.value) {
                boundaries.push(Boundary {
                    key: self.place(&piece.key),
                    value: piece.value.clone(),
                });
            }
        });
        let first = boundaries.first_mut().expect("the range is described");
        if first.value == value_of(&around.before) {
            let reach = around.before.as_ref().map(|before| &before.key);
            first.key = reach
                .filter(|key| *key >= limit.begin())
                .unwrap_or(limit.begin())
                .clone();
        }
        let begin = first.key.clone();
        let existing = value_of(&around.at_end);
        let continues = boundaries.last().map(|last| &last.value) == Some(&existing);
        let next = around
            .after
            .clone()
            .filter(|after| after.key <= *limit.end());
        let end = match (continues, next) {
            (true, Some(next)) => next,
            (true, None) => Boundary {
                key: limit.end().clone(),
                value: existing,
            },
            (false, _) => Boundary {
                key: located.end().clone(),
                value: existing,
            },
        };
        let trailing = match &around.after {
            Some(after) => successor(&after.key),
            None => KeyRange::starting_with(self.prefix.clone()).end().clone(),
        };
        let guards = [
            span(&key_of(&around.before), located.begin()),
            span(&key_of(&around.at_end), &trailing),
        ];
        let cleared = span(&begin, &end.key);
        boundaries.push(end);
        assert!(
            boundaries
                .windows(2)
                .all(|pair| pair[0].value != pair[1].value || pair[1].key == *limit.end()),
            "neighbouring regions differ"
        );
        Rewrite {
            guards: guards
                .into_iter()
                .filter(|guard| !guard.is_empty())
                .collect(),
            cleared,
            boundaries,
        }
    }
}

pub struct Plot {
    pub keys: KeyRange,
    pub value: Bytes,
}

pub fn pieced(keys: &KeyRange, plots: &[Plot]) -> Vec<Boundary> {
    let mut reached = keys.begin().clone();
    let mut pieces = Vec::with_capacity(2 * plots.len() + 1);
    plots.iter().for_each(|plot| {
        if reached < *plot.keys.begin() {
            pieces.push(Boundary {
                key: reached.clone(),
                value: Bytes::new(),
            });
        }
        reached = plot.keys.end().clone();
        pieces.push(Boundary {
            key: plot.keys.begin().clone(),
            value: plot.value.clone(),
        });
    });
    if reached < *keys.end() {
        pieces.push(Boundary {
            key: reached,
            value: Bytes::new(),
        });
    }
    pieces
}

pub fn uniform(keys: &KeyRange, value: Bytes) -> Vec<Boundary> {
    vec![Boundary {
        key: keys.begin().clone(),
        value,
    }]
}

pub fn covered(regions: &[Region]) -> KeyRange {
    let (first, last) = (regions.first(), regions.last());
    first.zip(last).map_or_else(
        || whole().until(&Bytes::new()),
        |(first, last)| span(first.keys.begin(), last.keys.end()),
    )
}
