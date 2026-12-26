use bytes::Bytes;
use crustacean_core::{
    key::{KeyRange, successor},
    version::Version,
};
use crustacean_runtime::fault::Fault;

use crate::{
    change::{Change, Kind},
    database::Row,
    file::chunks::{Chunks, Versions},
};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Touched {
    Keys(Interval),
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Interval {
    begin: Bytes,
    end: Bytes,
}

impl Touched {
    fn by(change: Change) -> Result<Self, Fault> {
        match change.kind {
            Kind::SEALED => Ok(Self::Unknown),
            Kind::CLEAR_RANGE => Ok(Self::Keys(Interval {
                begin: change.first,
                end: change.second,
            })),
            kind if kind.is_single_key() => Ok(Self::Keys(Interval {
                end: successor(&change.first),
                begin: change.first,
            })),
            _ => Err(Fault::violated("a logged mutation touches keys")),
        }
    }
}

pub struct Filter(Vec<Interval>);

impl From<&[KeyRange]> for Filter {
    fn from(ranges: &[KeyRange]) -> Self {
        let mut ranges: Vec<Interval> = ranges
            .iter()
            .filter(|range| !range.is_empty())
            .map(|range| Interval {
                begin: range.begin().clone(),
                end: range.end().clone(),
            })
            .collect();
        ranges.sort_by(|left, right| left.begin.cmp(&right.begin));
        Self(ranges.into_iter().fold(Vec::new(), |mut merged, range| {
            match merged.last_mut() {
                Some(last) if last.end >= range.begin => {
                    last.end = last.end.clone().max(range.end);
                }
                _ => merged.push(range),
            }
            merged
        }))
    }
}

impl Filter {
    pub fn is_coalesced(&self) -> bool {
        self.0.windows(2).all(|pair| pair[0].end < pair[1].begin)
    }

    fn covers(&self, keys: &Interval) -> bool {
        self.0
            .iter()
            .any(|range| range.begin < keys.end && keys.begin < range.end)
    }

    pub fn admits(&self, keys: &KeyRange) -> bool {
        self.covers(&Interval {
            begin: keys.begin().clone(),
            end: keys.end().clone(),
        })
    }

    fn wants(&self, chunks: &Chunks) -> Result<bool, Fault> {
        let mut left = chunks.changes()?.map(Vec::into_iter);
        let mut wanted = left.is_none();
        while let (false, Some(change)) = (wanted, left.as_mut().and_then(Iterator::next)) {
            wanted = match Touched::by(change)? {
                Touched::Unknown => true,
                Touched::Keys(keys) => self.covers(&keys),
            };
        }
        Ok(wanted)
    }

    pub fn wanted(&self, rows: Vec<Row>, block_versions: i64) -> Result<Vec<Row>, Fault> {
        let mut versions = Versions::new(block_versions);
        rows.into_iter().try_for_each(|row| versions.add(row))?;
        let decided: Vec<(Version, bool)> = versions
            .iter()
            .map(|(version, chunks)| Ok((version, self.wants(chunks)?)))
            .collect::<Result<_, Fault>>()?;
        let wanted = decided.into_iter().filter(|(_, is_wanted)| *is_wanted);
        Ok(wanted
            .filter_map(|(version, _)| versions.remove(version))
            .flat_map(Chunks::into_rows)
            .collect())
    }
}
