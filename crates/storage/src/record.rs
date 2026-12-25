use bytes::Bytes;

use crustacean_runtime::fault::Fault;

const SEALED: u32 = 1 << 31;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Set,
    Clear,
    ClearToEnd,
    SnapshotItem,
    SnapshotEnd,
    SnapshotAbort,
    Commit,
    Rollback,
    SnapshotItemDelta,
}

impl TryFrom<u32> for Kind {
    type Error = Fault;

    fn try_from(code: u32) -> Result<Self, Fault> {
        [
            Self::Set,
            Self::Clear,
            Self::ClearToEnd,
            Self::SnapshotItem,
            Self::SnapshotEnd,
            Self::SnapshotAbort,
            Self::Commit,
            Self::Rollback,
            Self::SnapshotItemDelta,
        ]
        .into_iter()
        .find(|kind| *kind as u32 == code)
        .ok_or_else(|| Fault::violated("the log holds known records"))
    }
}

impl Kind {
    pub fn is_mark(self) -> bool {
        match self {
            Self::SnapshotEnd | Self::SnapshotAbort | Self::Commit | Self::Rollback => true,
            Self::Set
            | Self::Clear
            | Self::ClearToEnd
            | Self::SnapshotItem
            | Self::SnapshotItemDelta => false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sealing {
    Plain,
    Sealed,
}

#[derive(Clone, Copy, Debug)]
pub struct Header {
    code: u32,
    first: i32,
    second: i32,
}

impl Header {
    pub const BYTES: usize = 12;

    pub fn new(kind: Kind, sealing: Sealing, first: &[u8], second: &[u8]) -> Self {
        let flag = match sealing {
            Sealing::Plain => 0,
            Sealing::Sealed => SEALED,
        };
        Self {
            code: kind as u32 | flag,
            first: first.len() as i32,
            second: second.len() as i32,
        }
    }

    pub fn zero_filled(start: &[u8]) -> Result<Self, Fault> {
        let word = |index: usize| {
            u32::from_le_bytes(std::array::from_fn(|at| {
                start.get(index * 4 + at).copied().unwrap_or_default()
            }))
        };
        let header = Self {
            code: word(0),
            first: word(1) as i32,
            second: word(2) as i32,
        };
        (header.first >= 0 && header.second >= 0)
            .then_some(header)
            .ok_or_else(|| Fault::violated("a record has a length"))
    }

    pub fn to_bytes(self) -> [u8; Self::BYTES] {
        let words = [self.code, self.first as u32, self.second as u32].map(u32::to_le_bytes);
        std::array::from_fn(|at| words[at / 4][at % 4])
    }

    pub fn code(&self) -> u32 {
        self.code & !SEALED
    }

    pub fn kind(&self) -> Result<Kind, Fault> {
        Kind::try_from(self.code())
    }

    pub fn sealing(&self) -> Sealing {
        match self.code & SEALED {
            0 => Sealing::Plain,
            _ => Sealing::Sealed,
        }
    }

    pub fn payload(&self) -> usize {
        (self.first + self.second) as usize
    }

    pub fn divide(&self, payload: Bytes) -> Result<Record, Fault> {
        let first = self.first as usize;
        Ok(Record {
            kind: self.kind()?,
            first: payload.slice(..first),
            second: payload.slice(first..self.payload()),
        })
    }
}

#[derive(Clone, Debug)]
pub struct Record {
    pub kind: Kind,
    pub first: Bytes,
    pub second: Bytes,
}
