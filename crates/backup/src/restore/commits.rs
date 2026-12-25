use std::collections::{BTreeMap, btree_map};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
};

use super::block::{Entry, Texts};
use crate::{
    change::{Change, Kind},
    trace::{Grouped, unsigned},
};

const HASH_BYTES: usize = 1;
const SUFFIX_BYTES: usize = HASH_BYTES + 8 + 4;
const HEADER_BYTES: usize = 8 + 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Continuity {
    Unbroken,
    Headless { part: u32 },
    Broken { current: u32, part: u32 },
}

impl Continuity {
    pub fn complaint(self, key: &[u8]) -> Option<Event> {
        let event = unsigned(Severity::Error, c"FastRestoreLoader");
        let key = || Grouped(key).to_string();
        match self {
            Self::Unbroken => None,
            Self::Headless { part } => Some(
                event
                    .detail(c"FirstPartNotZero", i64::from(part))
                    .detail(c"KeyInput", key()),
            ),
            Self::Broken { current, part } => Some(
                event
                    .detail(c"CurrentPart1", i64::from(current))
                    .detail(c"CurrentPart2", i64::from(part))
                    .detail(c"KeyInput", key())
                    .detail(
                        c"Hint",
                        "Check if the same range or log file has been processed more than once",
                    ),
            ),
        }
    }
}

struct Commit {
    part: u32,
    list: Vec<u8>,
}

#[derive(Default)]
pub struct Commits(BTreeMap<[u8; 8], Commit>);

pub struct Position {
    pub version: Version,
    part: u32,
}

impl TryFrom<&Entry> for Position {
    type Error = Fault;

    fn try_from(entry: &Entry) -> Result<Self, Fault> {
        let suffix = entry.key.len().saturating_sub(SUFFIX_BYTES);
        let mut texts = Texts::new(entry.key.slice(suffix..));
        texts.take(HASH_BYTES)?;
        Ok(Self {
            version: Version(texts.big_u64()? as i64),
            part: texts.big_u32()?,
        })
    }
}

impl Commits {
    pub fn append(&mut self, position: &Position, value: &[u8]) -> Continuity {
        let part = position.part;
        match self.0.entry(position.version.0.to_le_bytes()) {
            btree_map::Entry::Vacant(slot) => {
                slot.insert(Commit {
                    part: 0,
                    list: value.to_vec(),
                });
                match part {
                    0 => Continuity::Unbroken,
                    _ => Continuity::Headless { part },
                }
            }
            btree_map::Entry::Occupied(mut known) => {
                let commit = known.get_mut();
                commit.list.extend_from_slice(value);
                let current = std::mem::replace(&mut commit.part, part);
                match part == current.wrapping_add(1) {
                    true => Continuity::Unbroken,
                    false => Continuity::Broken { current, part },
                }
            }
        }
    }

    pub fn into_changes(self) -> impl Iterator<Item = Result<(Version, Vec<Change>), Fault>> {
        self.0.into_iter().map(|(version, commit)| {
            let version = Version(i64::from_le_bytes(version));
            changes(commit.list.into()).map(|changes| (version, changes))
        })
    }
}

fn changes(list: Bytes) -> Result<Vec<Change>, Fault> {
    let length = list.len();
    let mut texts = Texts::new(list);
    texts.little_u64()?;
    assert_eq!(texts.little_u32()? as usize, length - HEADER_BYTES);
    let mut changes = Vec::new();
    while !texts.is_empty() {
        let kind = Kind(texts.little_u32()? as u8);
        let (first, second) = (texts.little_u32()?, texts.little_u32()?);
        changes.push(Change {
            kind,
            first: texts.take(first as usize)?,
            second: texts.take(second as usize)?,
        });
    }
    Ok(changes)
}
