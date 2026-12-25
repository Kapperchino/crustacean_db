use std::{collections::BTreeSet, fmt};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};

use crate::{
    identity::{Id, describe},
    reports::spell_ranges,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Invalid,
    Prepare,
    Running,
    Completing,
    Deleting,
    Unknown(i32),
}

impl From<i32> for Phase {
    fn from(number: i32) -> Self {
        match number {
            0 => Self::Invalid,
            1 => Self::Prepare,
            2 => Self::Running,
            3 => Self::Completing,
            4 => Self::Deleting,
            _ => Self::Unknown(number),
        }
    }
}

impl From<Phase> for i32 {
    fn from(phase: Phase) -> Self {
        match phase {
            Phase::Invalid => 0,
            Phase::Prepare => 1,
            Phase::Running => 2,
            Phase::Completing => 3,
            Phase::Deleting => 4,
            Phase::Unknown(number) => number,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoveRecord {
    pub id: Id,
    pub version: Version,
    pub ranges: Vec<KeyRange>,
    pub priority: i32,
    pub sources: BTreeSet<Id>,
    pub destinations: BTreeSet<Id>,
    pub checkpoints: BTreeSet<Id>,
    pub phase: Phase,
    pub mode: i32,
}

impl MoveRecord {
    pub fn begun(id: Id) -> Self {
        Self {
            id,
            version: Version(0),
            ranges: Vec::new(),
            priority: 0,
            sources: BTreeSet::new(),
            destinations: BTreeSet::new(),
            checkpoints: BTreeSet::new(),
            phase: Phase::Invalid,
            mode: 0,
        }
    }

    pub fn tombstone(id: Id) -> Self {
        Self {
            version: Version(-1),
            phase: Phase::Deleting,
            ..Self::begun(id)
        }
    }

    pub fn range(&self) -> &KeyRange {
        self.ranges.first().expect("a data move has a range")
    }
}

impl fmt::Display for MoveRecord {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let list = |ids: &BTreeSet<Id>| describe(&ids.iter().copied().collect::<Vec<_>>());
        write!(
            formatter,
            "DataMoveMetaData: [ID]: {}, [Range]: {}, [Phase]: {}, [Source Servers]: {}, [Destination Servers]: {}, [Checkpoints]: {}",
            self.id.summary(),
            spell_ranges(&self.ranges),
            i32::from(self.phase),
            list(&self.sources),
            list(&self.destinations),
            list(&self.checkpoints),
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checkpoint {
    pub id: Id,
    pub mover: Id,
    pub keys: KeyRange,
    pub sources: Vec<Id>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Retired {
    pub id: Id,
    pub value: Bytes,
    pub description: String,
}
