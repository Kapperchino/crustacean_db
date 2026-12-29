use bytes::Bytes;
use crustacean_backup::database::{Isolation, Row, Rows, Selection, Transaction};
use crustacean_core::{
    key::{KeyRange, successor},
    selector::KeySelector,
};
use crustacean_runtime::fault::Fault;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Portion {
    pub rows: i32,
    pub bytes: Option<i32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Boundary {
    pub key: Bytes,
    pub value: Bytes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Remainder {
    Nothing,
    More,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Regions {
    pub boundaries: Vec<Boundary>,
    pub remainder: Remainder,
}

fn within(prefix: &[u8], key: &[u8]) -> Bytes {
    [prefix, key].concat().into()
}

fn located(prefix: &[u8], range: &KeyRange) -> Result<KeyRange, Fault> {
    KeyRange::new(within(prefix, range.begin()), within(prefix, range.end()))
        .map_err(Fault::genuine)
}

impl Regions {
    fn aligned(prefix: &[u8], range: &KeyRange, rows: Rows) -> Result<Self, Fault> {
        let limited = matches!(rows, Rows::Limited(_));
        let rows = rows.every();
        let place = located(prefix, range)?;
        let own = |row: &&Row| row.key.starts_with(prefix);
        let first = rows
            .first()
            .filter(own)
            .filter(|row| row.key <= *place.begin());
        let opening = Boundary {
            key: range.begin().clone(),
            value: first.map_or_else(Bytes::new, |row| row.value.clone()),
        };
        let inner = rows
            .iter()
            .filter(|row| *place.begin() < row.key && row.key < *place.end())
            .map(|row| Boundary {
                key: row.key.slice(prefix.len()..),
                value: row.value.clone(),
            });
        let mut boundaries: Vec<Boundary> = [opening].into_iter().chain(inner).collect();
        let last = rows.last();
        let reaches_end = last.is_some_and(|row| row.key >= *place.end());
        let remainder = match limited && !reaches_end {
            true => Remainder::More,
            false => Remainder::Nothing,
        };
        if remainder == Remainder::Nothing {
            let beyond = last.filter(own).filter(|row| row.key > *place.end());
            let value = match (beyond, boundaries.last()) {
                (Some(_), Some(reached)) => reached.value.clone(),
                _ => last.map_or_else(Bytes::new, |row| row.value.clone()),
            };
            boundaries.push(Boundary {
                key: range.end().clone(),
                value,
            });
        }
        Ok(Self {
            boundaries,
            remainder,
        })
    }

    pub async fn read(
        transaction: &impl Transaction,
        prefix: &[u8],
        range: &KeyRange,
        portion: Portion,
    ) -> Result<Self, Fault> {
        let place = located(prefix, range)?;
        let selection = Selection {
            begin: KeySelector::last_at_or_before(place.begin().clone()),
            end: KeySelector::first_after(place.end().clone()),
            rows: Some(portion.rows),
            bytes: portion.bytes,
            least_rows: 2,
            ..Selection::from(&place)
        };
        let rows = transaction.select(&selection).await?;
        Self::aligned(prefix, range, rows)
    }

    fn whole(prefix: &[u8], range: &KeyRange, rows: Rows) -> Result<Self, Fault> {
        let place = located(prefix, range)?;
        let edges = {
            let (Rows::Complete(rows) | Rows::Limited(rows)) = &rows;
            let own = |row: &&Row| row.key.starts_with(prefix);
            let bare = |row: &Row| row.key.slice(prefix.len()..);
            let first = rows.first().filter(own);
            let first = first.filter(|row| row.key < *place.begin()).map(bare);
            let last = rows.last().filter(own);
            let last = last.filter(|row| row.key >= *place.end());
            (first, last.map(|row| (bare(row), row.value.clone())))
        };
        let mut regions = Self::aligned(prefix, range, rows)?;
        let (first, last) = edges;
        if let (Some(key), Some(opening)) = (first, regions.boundaries.first_mut()) {
            opening.key = key;
        }
        if let (Some((key, value)), Some(ending)) = (last, regions.boundaries.last_mut()) {
            *ending = Boundary { key, value };
        }
        Ok(regions)
    }

    pub async fn read_whole(
        transaction: &impl Transaction,
        prefix: &[u8],
        range: &KeyRange,
        portion: Portion,
    ) -> Result<Self, Fault> {
        let place = located(prefix, range)?;
        let end = KeySelector::first_at_or_after(place.end().clone());
        let selection = Selection {
            begin: KeySelector::last_at_or_before(place.begin().clone()),
            end: KeySelector {
                offset: end.offset + 1,
                ..end
            },
            rows: Some(portion.rows),
            bytes: portion.bytes,
            least_rows: 2,
            ..Selection::from(&place)
        };
        let rows = transaction.select(&selection).await?;
        Self::whole(prefix, range, rows)
    }
}

pub async fn assign(
    transaction: impl Transaction,
    prefix: &'static [u8],
    range: KeyRange,
    value: Bytes,
) -> Result<(), Fault> {
    let place = located(prefix, &range)?;
    let end = place.end();
    let selection = Selection {
        begin: KeySelector::last_at_or_before(end.clone()),
        end: KeySelector::first_after(end.clone()),
        rows: Some(1),
        isolation: Isolation::Snapshot,
        ..Selection::from(&place)
    };
    let rows = transaction.select(&selection).await?.every();
    let old = rows.first().filter(|row| row.key.starts_with(prefix));
    let read_from = old.map_or(Bytes::from_static(prefix), |row| row.key.clone());
    let guarded = KeyRange::new(read_from, successor(end)).map_err(Fault::genuine)?;
    if !guarded.is_empty() {
        transaction.guard_reads(&guarded)?;
    }
    transaction.clear(&place)?;
    transaction.set(place.begin(), &value)?;
    transaction.set(end, old.map_or(b"", |row| row.value.as_ref()))
}
