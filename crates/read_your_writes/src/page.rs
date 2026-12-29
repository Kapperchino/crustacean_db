use bytes::Bytes;
use crustacean_core::{key::KeyRange, protocol::Row, selector::KeySelector};
use crustacean_runtime::fault::Fault;

use crate::{edge::Edge, known::Rows, selector::Extremes, written::END_OF_KEYS};

const ROW_OVERHEAD: usize = 8;
const MOST_DOUBLINGS: u32 = 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub rows: Option<i32>,
    pub least_rows: i32,
    pub bytes: Option<i32>,
}

impl Limits {
    pub const ONE_ROW: Self = Self {
        rows: Some(1),
        least_rows: 1,
        bytes: None,
    };

    pub fn is_reached(&self) -> bool {
        self.rows == Some(0) || (self.bytes == Some(0) && self.least_rows == 0)
    }

    pub fn after(&self, row: &Row) -> Self {
        let size = (ROW_OVERHEAD + row.payload()) as i32;
        Self {
            rows: self.rows.map(|rows| rows - 1),
            least_rows: (self.least_rows - 1).max(0),
            bytes: self.bytes.map(|bytes| (bytes - size).max(0)),
        }
    }

    pub fn for_request(&self, extra_rows: i64, offset: i32, earlier: u32, most_bytes: i32) -> Self {
        let bounded = |rows: i64| rows.max(offset.into()).min(i32::MAX.into()) as i32;
        let widened = |rows: i32| bounded(i64::from(rows.max(1)) + extra_rows);
        let doublings = earlier.min(MOST_DOUBLINGS);
        Self {
            least_rows: bounded(1 + extra_rows),
            rows: match (self.rows, self.bytes) {
                (Some(rows), _) => Some(widened(rows)),
                (None, Some(0)) => Some(widened(1)),
                (None, _) => None,
            },
            bytes: self
                .bytes
                .filter(|bytes| *bytes != 0)
                .map(|bytes| (i64::from(bytes) << doublings).min(most_bytes.into()) as i32),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Query {
    pub begin: KeySelector,
    pub end: KeySelector,
    pub limits: Limits,
}

impl Query {
    pub fn normalized(self) -> Self {
        Self {
            begin: self.begin.normalized(),
            end: self.end.normalized(),
            limits: self.limits,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Rest {
    #[default]
    Nothing,
    More,
}

impl From<bool> for Rest {
    fn from(more: bool) -> Self {
        match more {
            true => Self::More,
            false => Self::Nothing,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Page {
    pub rows: Rows,
    pub rest: Rest,
    pub extremes: Extremes,
    pub through: Option<Bytes>,
}

impl Page {
    pub fn bare(extremes: Extremes) -> Self {
        Self {
            extremes,
            ..Self::default()
        }
    }

    fn known_between(&self, begin: Bytes, end: Edge) -> Result<Option<KeyRange>, Fault> {
        (end > begin)
            .then(|| KeyRange::new(begin, end.key()).map_err(Fault::genuine))
            .transpose()
    }

    pub fn known(&self, query: &Query) -> Result<Option<KeyRange>, Fault> {
        let begin = match (self.extremes.begin, query.begin.offset) {
            (true, _) => Bytes::new(),
            (false, ..=1) => query.begin.key.clone(),
            (false, _) => Bytes::from_static(END_OF_KEYS),
        };
        let end = match (self.extremes.end, self.rest, query.end.offset) {
            (true, ..) => Bytes::from_static(END_OF_KEYS),
            (false, Rest::Nothing, 1..) => query.end.key.clone(),
            _ => Bytes::new(),
        };
        let end = Edge::from(end);
        match self.rows.first().zip(self.rows.last()) {
            None => self.known_between(begin, end),
            Some((first, last)) => {
                let last = Edge::from(&last.key);
                let end = match (&self.through, self.rest) {
                    (Some(through), _) => end.max(through.into()),
                    (None, Rest::Nothing) if last < end => end,
                    _ => last.next(),
                };
                self.known_between(begin.min(first.key.clone()), end)
            }
        }
    }

    pub fn known_in_reverse(&self, query: &Query) -> Result<Option<KeyRange>, Fault> {
        let begin = match (self.extremes.begin, self.rest, query.begin.offset) {
            (true, ..) => Bytes::new(),
            (false, Rest::Nothing, ..=1) => query.begin.key.clone(),
            _ => Bytes::from_static(END_OF_KEYS),
        };
        let end = match (self.extremes.end, query.end.offset) {
            (true, _) => Bytes::from_static(END_OF_KEYS),
            (false, 1..) => query.end.key.clone(),
            _ => Bytes::new(),
        };
        let end = Edge::from(end);
        match self.rows.first().zip(self.rows.last()) {
            None => self.known_between(begin, end),
            Some((first, last)) => {
                let begin = match (&self.through, self.rest) {
                    (Some(through), _) => begin.min(through.clone()),
                    (None, Rest::Nothing) if last.key > begin => begin,
                    _ => last.key.clone(),
                };
                let first = Edge::from(&first.key);
                let end = match first < end {
                    true => end,
                    false => first.next(),
                };
                self.known_between(begin, end)
            }
        }
    }
}
