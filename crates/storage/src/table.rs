use bytes::Bytes;
use crustacean_core::{
    key::KeyRange,
    treap::{Entry, Measure, Treap},
};

const NODE_BYTES: u64 = 72;
const BLOCK_HEADER_BYTES: u64 = 32;
const LARGEST_POOLED_BLOCK: u64 = 8192;

#[derive(Clone, Default)]
struct Footprint(u64);

impl Measure<Bytes> for Footprint {
    fn of(key: &Bytes, value: &Bytes) -> Self {
        Self(NODE_BYTES + block_bytes((key.len() + value.len()) as u64))
    }

    fn combine(&self, other: &Self) -> Self {
        Self(self.0 + other.0)
    }
}

fn block_bytes(payload: u64) -> u64 {
    let whole = payload + BLOCK_HEADER_BYTES;
    match payload {
        0 => 0,
        1..=26 => 32,
        27..=58 => 64,
        _ if whole > LARGEST_POOLED_BLOCK => whole,
        _ => whole.next_power_of_two().max(128),
    }
}

#[derive(Clone, Debug)]
pub enum Change {
    Set { key: Bytes, value: Bytes },
    Clear(KeyRange),
    ClearToEnd { from: Bytes },
}

impl Change {
    pub fn payload(&self) -> i64 {
        let bytes = match self {
            Self::Set { key, value } => key.len() + value.len(),
            Self::Clear(range) => range.begin().len() + range.end().len(),
            Self::ClearToEnd { from } => from.len(),
        };
        bytes as i64
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    Ascending,
    Descending,
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub rows: usize,
    pub bytes: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub key: Bytes,
    pub value: Bytes,
}

impl Row {
    const REFERENCE_BYTES: i64 = 24;

    fn cost(&self) -> i64 {
        Self::REFERENCE_BYTES + (self.key.len() + self.value.len()) as i64
    }
}

impl From<Entry<'_, Bytes>> for Row {
    fn from(entry: Entry<'_, Bytes>) -> Self {
        Self {
            key: entry.key.clone(),
            value: entry.value.clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Extent {
    Exhausted,
    Limited,
}

pub struct Scan {
    pub rows: Vec<Row>,
    pub extent: Extent,
}

#[derive(Clone, Default)]
pub struct Table(Treap<Bytes, Footprint>);

impl Table {
    pub fn bytes(&self) -> i64 {
        self.0.measure().0 as i64
    }

    pub fn apply(&mut self, change: &Change) {
        let rows = std::mem::take(&mut self.0);
        self.0 = match change {
            Change::Set { key, value } => rows.insert(key.clone(), value.clone()),
            Change::Clear(range) => rows.without(range),
            Change::ClearToEnd { from } => rows.split(from).before,
        };
    }

    pub fn get(&self, key: &[u8]) -> Option<&Bytes> {
        self.0.get(key)
    }

    pub fn starting_at<'a>(
        &'a self,
        key: &[u8],
    ) -> impl Iterator<Item = Entry<'a, Bytes>> + use<'a> {
        self.0.starting_at(key)
    }

    pub fn scan(&self, range: &KeyRange, limits: Limits, order: Order) -> Scan {
        let entries = self.0.within(range);
        match order {
            Order::Ascending => Self::collect(entries, limits),
            Order::Descending => Self::collect(entries.rev(), limits),
        }
    }

    fn collect<'a>(entries: impl Iterator<Item = Entry<'a, Bytes>>, limits: Limits) -> Scan {
        let rows: Vec<Row> = entries
            .take(limits.rows)
            .map(Row::from)
            .scan(limits.bytes, |budget, row| {
                let affordable = *budget > 0;
                *budget -= row.cost();
                affordable.then_some(row)
            })
            .collect();
        let spent: i64 = rows.iter().map(Row::cost).sum();
        let extent = match limits.rows {
            0 => Extent::Exhausted,
            most if rows.len() == most || spent >= limits.bytes => Extent::Limited,
            _ => Extent::Exhausted,
        };
        Scan { rows, extent }
    }
}
