use bytes::Bytes;
use crustacean_core::{
    chained::ChainedMap,
    error::ErrorCode,
    key::{KeyRange, successor},
};
use crustacean_runtime::fault::Fault;

use crate::{database::Row, file::logs::hashed, restore::block::Texts};

const OLDEST_PROTOCOL: u64 = 0x0fdb_00a2_0009_0001;
const OBSOLETE: Fault = Fault::genuine(ErrorCode(2100));
const HEADER_BYTES: usize = 12;
const CLEAR_RANGE: u8 = 1;
const ENCRYPTED: u8 = 23;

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
    fn by(kind: u32, first: Bytes, second: Bytes) -> Result<Self, Fault> {
        match kind as u8 {
            ENCRYPTED => Ok(Self::Unknown),
            CLEAR_RANGE => Ok(Self::Keys(Interval {
                begin: first,
                end: second,
            })),
            0 | 2 | 6..=9 | 12..=20 => Ok(Self::Keys(Interval {
                end: successor(&first),
                begin: first,
            })),
            _ => Err(Fault::violated("a logged mutation touches keys")),
        }
    }
}

struct Place {
    version: i64,
    chunk: i32,
}

impl Place {
    fn of(key: &Bytes, block_versions: i64) -> Result<Self, Fault> {
        match key.as_ref() {
            [hash, place @ ..] if place.len() == HEADER_BYTES => {
                let (version, chunk) = place.split_at(8);
                let version = i64::from_be_bytes(std::array::from_fn(|index| version[index]));
                let chunk = i32::from_be_bytes(std::array::from_fn(|index| chunk[index]));
                match hashed((version / block_versions) as u32) == *hash {
                    true => Ok(Self { version, chunk }),
                    false => Err(Fault::violated("a log key has the hash of its version")),
                }
            }
            _ => Err(Fault::violated(
                "a log key has a hash, a version and a chunk",
            )),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Chain {
    Next(i32),
    Broken,
}

struct Group {
    chain: Chain,
    text: Vec<u8>,
    rows: Vec<Row>,
}

impl Group {
    fn new() -> Self {
        Self {
            chain: Chain::Next(0),
            text: Vec::new(),
            rows: Vec::new(),
        }
    }

    fn push(&mut self, chunk: i32, row: Row) {
        self.chain = match self.chain {
            Chain::Next(expected) if expected == chunk => {
                self.text.extend_from_slice(&row.value);
                Chain::Next(chunk + 1)
            }
            _ => {
                self.text.clear();
                Chain::Broken
            }
        };
        self.rows.push(row);
    }

    fn is_wanted(&self, filter: &Filter) -> Result<bool, Fault> {
        match self.chain {
            Chain::Broken | Chain::Next(0) => Ok(true),
            Chain::Next(_) => {
                let text = Bytes::copy_from_slice(&self.text);
                let mut texts = Texts::new(text.clone());
                let told = Self::header(&mut texts)?;
                match told as usize == text.len() - HEADER_BYTES {
                    false => Ok(true),
                    true => Self::matches(filter, texts),
                }
            }
        }
    }

    fn header(texts: &mut Texts) -> Result<u32, Fault> {
        match texts.little_u64()? {
            ..=OLDEST_PROTOCOL => Err(OBSOLETE),
            _ => texts.little_u32(),
        }
    }

    fn matches(filter: &Filter, mut texts: Texts) -> Result<bool, Fault> {
        let mut touched = Vec::new();
        while !texts.is_empty() {
            let kind = texts.little_u32()?;
            let first = texts.little_u32()? as usize;
            let second = texts.little_u32()? as usize;
            touched.push((kind, texts.take(first)?, texts.take(second)?));
        }
        let mut matched = false;
        let mut left = touched.into_iter();
        while let (false, Some((kind, first, second))) = (matched, left.next()) {
            matched = match Touched::by(kind, first, second)? {
                Touched::Unknown => true,
                Touched::Keys(keys) => filter.covers(&keys),
            };
        }
        Ok(matched)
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

    pub fn wanted(&self, rows: Vec<Row>, block_versions: i64) -> Result<Vec<Row>, Fault> {
        let mut places: ChainedMap<i64, usize> = ChainedMap::default();
        let mut groups: Vec<Group> = Vec::new();
        for row in rows {
            let Place { version, chunk } = Place::of(&row.key, block_versions)?;
            let known = places.get(&version).copied();
            let place = known.unwrap_or_else(|| {
                groups.push(Group::new());
                places.insert(version, groups.len() - 1);
                groups.len() - 1
            });
            groups[place].push(chunk, row);
        }
        let kept: Vec<usize> = places
            .iter()
            .map(|(_, place)| Ok((*place, groups[*place].is_wanted(self)?)))
            .filter_map(|decided: Result<_, Fault>| match decided {
                Ok((_, false)) => None,
                Ok((place, true)) => Some(Ok(place)),
                Err(fault) => Some(Err(fault)),
            })
            .collect::<Result<_, Fault>>()?;
        Ok(kept
            .into_iter()
            .flat_map(|place| std::mem::take(&mut groups[place].rows))
            .collect())
    }
}
