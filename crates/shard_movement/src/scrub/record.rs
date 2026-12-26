use std::fmt;

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::event::Value;

use crate::{identity::Id, reasons::NOT_IMPLEMENTED, reports::printable, scrub::subject::Subject};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(i32)]
pub enum Kind {
    Regions = 1,
    Replicas,
    Locations,
    Servers,
}

impl Kind {
    pub const ALL: [Self; 4] = [
        Self::Regions,
        Self::Replicas,
        Self::Locations,
        Self::Servers,
    ];
}

impl TryFrom<i32> for Kind {
    type Error = ErrorCode;

    fn try_from(number: i32) -> Result<Self, Self::Error> {
        Self::ALL
            .into_iter()
            .find(|kind| *kind as i32 == number)
            .ok_or(NOT_IMPLEMENTED)
    }
}

impl From<Kind> for Value {
    fn from(kind: Kind) -> Self {
        Self::Number(kind as i64)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Unexamined,
    Running,
    Complete,
    Mismatched,
    Failed,
    Unknown(i32),
}

impl From<i32> for Phase {
    fn from(number: i32) -> Self {
        match number {
            0 => Self::Unexamined,
            1 => Self::Running,
            2 => Self::Complete,
            3 => Self::Mismatched,
            4 => Self::Failed,
            _ => Self::Unknown(number),
        }
    }
}

impl From<Phase> for i32 {
    fn from(phase: Phase) -> Self {
        match phase {
            Phase::Unexamined => 0,
            Phase::Running => 1,
            Phase::Complete => 2,
            Phase::Mismatched => 3,
            Phase::Failed => 4,
            Phase::Unknown(number) => number,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Engine(pub i32);

impl Engine {
    pub const ANY: Self = Self(8);
}

impl From<Engine> for Value {
    fn from(engine: Engine) -> Self {
        match engine {
            Engine(0) => "ssd-1",
            Engine(1) => "memory",
            Engine(2) => "ssd-2",
            Engine(3) => "ssd-redwood-1",
            Engine(4) => "memory-radixtree-beta",
            Engine(5) => "ssd-rocksdb-v1",
            Engine(6) => "ssd-sharded-rocksdb",
            Engine(7) => "none",
            Engine(_) => "unknown",
        }
        .into()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub id: Id,
    pub owner: Id,
    pub keys: KeyRange,
    pub kind: Kind,
    pub engine: Engine,
    pub phase: Phase,
}

impl Record {
    pub fn subject(&self) -> Subject {
        Subject {
            kind: self.kind,
            id: self.id,
        }
    }
}

impl fmt::Display for Record {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "AuditStorageState: [ID]: {}, [Range]: {} - {}, [Type]: {}, [Phase]: {}",
            self.id,
            printable(self.keys.begin()),
            printable(self.keys.end()),
            self.kind as i32,
            i32::from(self.phase),
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stretch {
    pub keys: KeyRange,
    pub phase: Phase,
    pub error: Bytes,
}
