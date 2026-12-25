use std::cmp::Ordering;

use bytes::Bytes;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{
    conflict::{Claims, Verdict},
    error::ErrorCode,
    interval::Interval,
    key::KeyRange,
    mutation::{Mutation, Operation},
    selector::{KeySelector, Position},
    treap::Entry,
    version::{Version, Versionstamp},
};

pub const MAX_FRAME: usize = 64 << 20;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitRequest {
    pub read_version: Version,
    pub reads: Vec<KeyRange>,
    pub writes: Vec<KeyRange>,
    pub operations: Vec<Operation>,
}

impl CommitRequest {
    pub fn stamped_keys(&self, stamp: Versionstamp) -> Vec<KeyRange> {
        self.operations
            .iter()
            .filter_map(|operation| operation.stamped_key(stamp))
            .collect()
    }

    pub fn claims<'a>(&'a self, stamped_keys: &'a [KeyRange]) -> Claims<'a> {
        Claims {
            read_version: self.read_version,
            reads: self.reads.iter().map(Interval::from).collect(),
            writes: stamped_keys
                .iter()
                .chain(&self.writes)
                .map(Interval::from)
                .collect(),
        }
    }

    pub fn finalize(&self, stamp: Versionstamp) -> impl Iterator<Item = Mutation> + '_ {
        self.operations
            .iter()
            .map(move |operation| operation.finalize(stamp))
    }

    pub fn outcome(&self, stamp: Versionstamp, verdict: &Verdict) -> Outcome {
        match verdict {
            Verdict::Commit => Outcome::Committed(stamp),
            Verdict::Conflict(reads) => {
                Outcome::Conflicted(reads.iter().map(|read| self.reads[*read].clone()).collect())
            }
            Verdict::TooOld => Outcome::Rejected(ErrorCode::TRANSACTION_TOO_OLD),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Committed(Versionstamp),
    Conflicted(Vec<KeyRange>),
    Rejected(ErrorCode),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Direction {
    Forward,
    Reverse,
}

impl Direction {
    pub fn over<I: DoubleEndedIterator>(self, items: I) -> Directed<I> {
        Directed {
            direction: self,
            items,
        }
    }

    pub fn compare(self, left: &Bytes, right: &Bytes) -> Ordering {
        match self {
            Self::Forward => left.cmp(right),
            Self::Reverse => right.cmp(left),
        }
    }

    pub fn entrance(self, range: &KeyRange) -> &Bytes {
        match self {
            Self::Forward => range.begin(),
            Self::Reverse => range.end(),
        }
    }

    pub fn exit(self, range: &KeyRange) -> &Bytes {
        match self {
            Self::Forward => range.end(),
            Self::Reverse => range.begin(),
        }
    }

    pub fn passed(self, range: &KeyRange, position: &Bytes) -> KeyRange {
        match self {
            Self::Forward => range.until(position),
            Self::Reverse => range.since(position),
        }
    }

    pub fn ahead(self, range: &KeyRange, position: &Bytes) -> KeyRange {
        match self {
            Self::Forward => range.since(position),
            Self::Reverse => range.until(position),
        }
    }
}

pub struct Directed<I> {
    direction: Direction,
    items: I,
}

impl<I: DoubleEndedIterator> Iterator for Directed<I> {
    type Item = I::Item;

    fn next(&mut self) -> Option<I::Item> {
        match self.direction {
            Direction::Forward => self.items.next(),
            Direction::Reverse => self.items.next_back(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeQuery {
    pub range: KeyRange,
    pub direction: Direction,
    pub row_limit: usize,
    pub byte_limit: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Query {
    Get(Bytes),
    Resolve(KeySelector),
    Range(RangeQuery),
    Size(KeyRange),
    SplitPoints { range: KeyRange, chunk: usize },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Request {
    ReadVersion,
    Reboot,
    Read {
        version: Version,
        query: Query,
    },
    Commit(CommitRequest),
    Watch {
        key: Bytes,
        known: Option<Bytes>,
        version: Version,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Row {
    pub key: Bytes,
    pub value: Bytes,
}

impl Row {
    const OVERHEAD: usize = 24;

    pub fn weight(&self) -> usize {
        Self::OVERHEAD + self.payload()
    }

    pub fn payload(&self) -> usize {
        self.key.len() + self.value.len()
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Continuation {
    Exhausted,
    More,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Response {
    ReadVersion(Version),
    Value(Option<Bytes>),
    Position(Position),
    Rows {
        rows: Vec<Row>,
        continuation: Continuation,
    },
    Size(usize),
    Keys(Vec<Bytes>),
    Committed(Versionstamp),
    Conflicted(Vec<KeyRange>),
    Changed(Version),
    Failed(ErrorCode),
}

impl From<Outcome> for Response {
    fn from(outcome: Outcome) -> Self {
        match outcome {
            Outcome::Committed(stamp) => Self::Committed(stamp),
            Outcome::Conflicted(ranges) => Self::Conflicted(ranges),
            Outcome::Rejected(error) => Self::Failed(error),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope<T> {
    pub id: u64,
    pub body: T,
}

impl<T: Serialize + DeserializeOwned> Envelope<T> {
    pub fn encode(&self) -> Result<Bytes, postcard::Error> {
        postcard::to_stdvec(self).map(Bytes::from)
    }

    pub fn decode(frame: &[u8]) -> Result<Self, postcard::Error> {
        postcard::from_bytes(frame)
    }
}
