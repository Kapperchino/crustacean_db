use std::iter::Peekable;

use bytes::Bytes;
use crustacean_backup::database::Row;
use crustacean_core::key::KeyRange;

use crate::session::{Session, View};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    Set(Bytes),
    Clear,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Draft {
    pub range: KeyRange,
    pub change: Option<Change>,
}

impl Draft {
    pub fn row(&self) -> Option<Row> {
        match &self.change {
            Some(Change::Set(value)) => Some(Row {
                key: self.range.begin().clone(),
                value: value.clone(),
            }),
            Some(Change::Clear) | None => None,
        }
    }

    fn passes(&self, row: &Row) -> bool {
        match self.change {
            Some(_) => row.key < *self.range.begin(),
            None => row.key < *self.range.end(),
        }
    }

    fn hides(&self, row: &Row) -> bool {
        self.change.is_some() && self.range.contains(&row.key)
    }
}

fn take_while(
    rows: &mut Peekable<impl Iterator<Item = Row>>,
    accepts: impl Fn(&Row) -> bool,
) -> Vec<Row> {
    std::iter::from_fn(|| rows.next_if(|row| accepts(row))).collect()
}

pub fn overlay(drafts: &[Draft], stored: Vec<Row>) -> Vec<Row> {
    let mut stored = stored.into_iter().peekable();
    let mut merged = drafts
        .iter()
        .flat_map(|draft| {
            let before = take_while(&mut stored, |row| draft.passes(row));
            take_while(&mut stored, |row| draft.hides(row));
            before.into_iter().chain(draft.row())
        })
        .collect::<Vec<_>>();
    merged.extend(stored);
    merged
}

pub fn merged(session: &impl Session, range: &KeyRange, stored: Vec<Row>) -> Vec<Row> {
    match session.view() {
        View::Stored => stored,
        View::Merged => overlay(&session.drafts(range), stored),
    }
}

pub fn drafted(session: &impl Session, key: &Bytes) -> Option<Vec<Row>> {
    match session.view() {
        View::Stored => None,
        View::Merged => session.draft(key).map(|change| {
            let draft = Draft {
                range: KeyRange::single(key.clone()),
                change: Some(change),
            };
            draft.row().into_iter().collect()
        }),
    }
}

pub fn row_within(range: &KeyRange, key: Bytes, value: Bytes) -> Option<Row> {
    range.contains(&key).then_some(Row { key, value })
}
