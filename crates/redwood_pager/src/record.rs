use std::{cell::RefCell, collections::HashMap};

use crate::ids::{PageId, QueueId, Version};

const REST_AFTER: u32 = 1000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Family(pub usize);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Chore {
    Read,
    Write,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stamina {
    Fresh,
    Spent,
}

thread_local! {
    static CHORES: RefCell<HashMap<(Family, Chore), u32>> = RefCell::default();
}

impl Family {
    pub fn tire(self, chore: Chore) -> Stamina {
        CHORES.with(|chores| {
            let mut chores = chores.borrow_mut();
            let done = chores.entry((self, chore)).or_default();
            *done = (*done + 1) % REST_AFTER;
            match *done {
                0 => Stamina::Spent,
                _ => Stamina::Fresh,
            }
        })
    }
}

#[derive(Clone, Debug)]
pub struct Decoded<R> {
    pub record: R,
    pub size: usize,
}

pub trait Codec: Clone + 'static {
    type Record: Clone + 'static;

    fn family(&self) -> Family;
    fn size(&self, record: &Self::Record) -> usize;
    fn encode(&self, record: &Self::Record, room: &mut [u8]);
    fn decode(&self, bytes: &[u8]) -> Option<Decoded<Self::Record>>;
    fn exceeds(&self, record: &Self::Record, limit: &Self::Record) -> bool;
}

fn number(bytes: &[u8], at: usize) -> Option<u32> {
    let field = bytes.get(at..)?.first_chunk()?;
    Some(u32::from_le_bytes(*field))
}

fn version(bytes: &[u8]) -> Option<Version> {
    let field = bytes.first_chunk()?;
    Some(Version(i64::from_le_bytes(*field)))
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PageIds;

impl Codec for PageIds {
    type Record = PageId;

    fn family(&self) -> Family {
        Family(0)
    }

    fn size(&self, _record: &PageId) -> usize {
        4
    }

    fn encode(&self, record: &PageId, room: &mut [u8]) {
        room.copy_from_slice(&record.0.to_le_bytes());
    }

    fn decode(&self, bytes: &[u8]) -> Option<Decoded<PageId>> {
        Some(Decoded {
            record: PageId(number(bytes, 0)?),
            size: 4,
        })
    }

    fn exceeds(&self, record: &PageId, limit: &PageId) -> bool {
        record > limit
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retired {
    pub version: Version,
    pub page: PageId,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Retirements;

impl Codec for Retirements {
    type Record = Retired;

    fn family(&self) -> Family {
        Family(1)
    }

    fn size(&self, _record: &Retired) -> usize {
        12
    }

    fn encode(&self, record: &Retired, room: &mut [u8]) {
        room[..8].copy_from_slice(&record.version.0.to_le_bytes());
        room[8..].copy_from_slice(&record.page.0.to_le_bytes());
    }

    fn decode(&self, bytes: &[u8]) -> Option<Decoded<Retired>> {
        Some(Decoded {
            record: Retired {
                version: version(bytes)?,
                page: PageId(number(bytes, 8)?),
            },
            size: 12,
        })
    }

    fn exceeds(&self, record: &Retired, limit: &Retired) -> bool {
        record.version > limit.version
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fate {
    Moved(PageId),
    Detached,
    Freed,
}

impl From<PageId> for Fate {
    fn from(id: PageId) -> Self {
        match id {
            PageId::NONE => Self::Freed,
            PageId(0) => Self::Detached,
            moved => Self::Moved(moved),
        }
    }
}

impl Fate {
    pub fn page(self) -> PageId {
        match self {
            Self::Freed => PageId::NONE,
            Self::Detached => PageId(0),
            Self::Moved(id) => id,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Remap {
    pub version: Version,
    pub original: PageId,
    pub fate: Fate,
}

impl Remap {
    pub fn cutoff(version: Version) -> Self {
        Self {
            version,
            original: PageId::NONE,
            fate: Fate::Freed,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Remaps;

impl Codec for Remaps {
    type Record = Remap;

    fn family(&self) -> Family {
        Family(2)
    }

    fn size(&self, _record: &Remap) -> usize {
        16
    }

    fn encode(&self, record: &Remap, room: &mut [u8]) {
        room[..8].copy_from_slice(&record.version.0.to_le_bytes());
        room[8..12].copy_from_slice(&record.original.0.to_le_bytes());
        room[12..].copy_from_slice(&record.fate.page().0.to_le_bytes());
    }

    fn decode(&self, bytes: &[u8]) -> Option<Decoded<Remap>> {
        Some(Decoded {
            record: Remap {
                version: version(bytes)?,
                original: PageId(number(bytes, 8)?),
                fate: Fate::from(PageId(number(bytes, 12)?)),
            },
            size: 16,
        })
    }

    fn exceeds(&self, record: &Remap, limit: &Remap) -> bool {
        record.version > limit.version
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExtentUse {
    pub queue: QueueId,
    pub extent: PageId,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ExtentUses;

impl Codec for ExtentUses {
    type Record = ExtentUse;

    fn family(&self) -> Family {
        Family(3)
    }

    fn size(&self, _record: &ExtentUse) -> usize {
        8
    }

    fn encode(&self, record: &ExtentUse, room: &mut [u8]) {
        room[..4].copy_from_slice(&record.queue.0.to_le_bytes());
        room[4..].copy_from_slice(&record.extent.0.to_le_bytes());
    }

    fn decode(&self, bytes: &[u8]) -> Option<Decoded<ExtentUse>> {
        Some(Decoded {
            record: ExtentUse {
                queue: QueueId(number(bytes, 0)?),
                extent: PageId(number(bytes, 4)?),
            },
            size: 8,
        })
    }

    fn exceeds(&self, record: &ExtentUse, limit: &ExtentUse) -> bool {
        record.queue > limit.queue
    }
}
