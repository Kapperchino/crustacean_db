use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    ops::Range,
};

use bytes::Bytes;
use crustacean_core::{tag::Tag, version::Version};
use crustacean_storage::location::Location;

use crate::packet::Message;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Entry {
    version: Version,
    start: u32,
    length: u32,
}

impl Entry {
    fn range(&self) -> Range<usize> {
        let start = self.start as usize;
        start..start + self.length as usize
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Persistence {
    Nothing,
    Possible,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PopRecord {
    Stale,
    Current,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Predecessor {
    Needed,
    Released,
}

pub struct Group {
    pub version: Version,
    pub count: usize,
    pub payload_bytes: i64,
    first: usize,
}

impl Group {
    fn starting_at(entries: &VecDeque<Entry>, first: usize) -> Option<Self> {
        let version = entries.get(first)?.version;
        let alone = Self {
            version,
            count: 0,
            payload_bytes: 0,
            first,
        };
        let group = entries
            .range(first..)
            .take_while(|entry| entry.version == version)
            .fold(alone, |group, entry| Self {
                count: group.count + 1,
                payload_bytes: group.payload_bytes + i64::from(entry.length)
                    - Message::PREFIX_BYTES as i64,
                ..group
            });
        Some(group)
    }

    fn range(&self) -> Range<usize> {
        self.first..self.first + self.count
    }
}

pub struct Origin {
    pub popped: Version,
    pub persistence: Persistence,
    pub pop_record: PopRecord,
    pub predecessor: Predecessor,
}

impl Origin {
    pub fn fresh(popped: Version) -> Self {
        Self {
            popped,
            persistence: Persistence::Nothing,
            pop_record: PopRecord::Stale,
            predecessor: Predecessor::Released,
        }
    }

    pub fn succeeding() -> Self {
        Self {
            predecessor: Predecessor::Needed,
            ..Self::fresh(Version(0))
        }
    }

    pub fn restored(popped: Version) -> Self {
        Self {
            popped,
            persistence: Persistence::Possible,
            pop_record: PopRecord::Current,
            predecessor: Predecessor::Released,
        }
    }
}

pub struct TagLog {
    pub tag: Tag,
    pub popped: Cell<Version>,
    pub recorded_pop: Cell<Version>,
    pub pop_record: Cell<PopRecord>,
    pub persistence: Cell<Persistence>,
    pub predecessor: Cell<Predecessor>,
    pub located_for: Cell<Version>,
    pub location: Cell<Location>,
    entries: RefCell<VecDeque<Entry>>,
}

impl TagLog {
    pub fn new(tag: Tag, origin: Origin) -> Self {
        Self {
            tag,
            popped: Cell::new(origin.popped),
            recorded_pop: Cell::new(Version(0)),
            pop_record: Cell::new(origin.pop_record),
            persistence: Cell::new(origin.persistence),
            predecessor: Cell::new(origin.predecessor),
            located_for: Cell::new(Version(0)),
            location: Cell::new(Location::START),
            entries: RefCell::new(VecDeque::new()),
        }
    }

    pub fn push(&self, version: Version, message: &Message<'_>) {
        self.entries.borrow_mut().push_back(Entry {
            version,
            start: message.start as u32,
            length: message.frame.len() as u32,
        });
    }

    pub fn is_empty(&self) -> bool {
        self.entries.borrow().is_empty()
    }

    pub fn group_after(&self, version: Version) -> Option<Group> {
        let entries = self.entries.borrow();
        let first = entries.partition_point(|entry| entry.version <= version);
        Group::starting_at(&entries, first)
    }

    pub fn frames(&self, group: &Group, packet: &Bytes) -> Vec<Bytes> {
        self.entries
            .borrow()
            .range(group.range())
            .map(|entry| packet.slice(entry.range()))
            .collect()
    }

    pub fn erase_oldest(&self, before: Version) -> Option<Group> {
        let mut entries = self.entries.borrow_mut();
        let oldest = Group::starting_at(&entries, 0).filter(|oldest| oldest.version < before)?;
        entries.drain(oldest.range());
        Some(oldest)
    }

    pub fn locate(&self, version: Version, location: Location) {
        self.location.set(location);
        self.located_for.set(version);
    }
}
