use std::{
    collections::{BTreeMap, VecDeque},
    ops::Range,
    rc::Rc,
};

use crustacean_core::version::Version;

use crate::message::{Message, Page};

const VERSION_HEADER: i32 = -1;
const LENGTH_BYTES: usize = 4;

pub struct Routed<P> {
    pub message: Message<P>,
    pub destinations: Vec<u16>,
}

#[derive(Clone, Copy, Debug)]
pub struct Shape {
    pub block_bytes: usize,
    pub largest_message: usize,
    pub full_reply_bytes: usize,
}

#[derive(Clone)]
struct Entry {
    version: Version,
    batch: Rc<[u8]>,
    span: Range<usize>,
}

#[derive(Default)]
struct Shelf {
    popped: Version,
    durable: Version,
    entries: VecDeque<Entry>,
}

#[derive(Default)]
struct Blocks {
    versions: VecDeque<Version>,
    room: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Popped {
    pub version: Version,
    pub durable: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Removal {
    Removed,
    Finished,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Unchanged,
    Raised,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Excerpt {
    pub contents: Vec<u8>,
    pub end: Version,
}

pub struct Ledger {
    shape: Shape,
    shelves: BTreeMap<u16, Shelf>,
    blocks: Blocks,
}

impl Blocks {
    fn store(&mut self, version: Version, sizes: &[usize], block_bytes: usize) {
        let mut remaining: usize = sizes.iter().sum();
        self.room = match self.versions.is_empty() {
            true => block_bytes.max(remaining),
            false => self.room,
        };
        sizes.iter().for_each(|size| {
            if *size > self.room {
                self.versions.push_back(version);
                self.room = block_bytes.max(remaining);
            }
            self.room -= size;
            remaining -= size;
        });
        self.versions.push_back(version);
    }
}

impl Ledger {
    pub fn new(shape: Shape, tags: u16) -> Self {
        Self {
            shape,
            shelves: (0..tags).map(|tag| (tag, Shelf::default())).collect(),
            blocks: Blocks::default(),
        }
    }

    pub fn commit<P: Page>(&mut self, version: Version, messages: &[Routed<P>]) -> Vec<usize> {
        let sizes: Vec<usize> = messages
            .iter()
            .map(|routed| routed.message.raw().len())
            .collect();
        if !sizes.is_empty() {
            self.blocks.store(version, &sizes, self.shape.block_bytes);
        }
        let batch: Rc<[u8]> = messages
            .iter()
            .flat_map(|routed| routed.message.raw())
            .copied()
            .collect();
        let largest = self.shape.largest_message;
        let mut start = 0;
        messages
            .iter()
            .zip(sizes)
            .flat_map(|(routed, size)| {
                let entry = Entry {
                    version,
                    batch: batch.clone(),
                    span: start..start + size,
                };
                start += size;
                let stored = self.shelve(&entry, &routed.destinations);
                std::iter::repeat_n(size - LENGTH_BYTES, stored)
            })
            .filter(|size| *size > largest)
            .collect()
    }

    fn shelve(&mut self, entry: &Entry, destinations: &[u16]) -> usize {
        destinations
            .iter()
            .filter(|tag| {
                let shelf = self.shelves.entry(**tag).or_default();
                let is_wanted = entry.version >= shelf.popped;
                shelf.entries.extend(is_wanted.then(|| entry.clone()));
                is_wanted
            })
            .count()
    }

    pub fn popped(&self, tag: u16) -> Version {
        self.shelves
            .get(&tag)
            .map_or(Version(0), |shelf| shelf.popped)
    }

    pub fn raise(&mut self, tag: u16, popped: Popped) -> Standing {
        match self.shelves.get_mut(&tag) {
            Some(shelf) if popped.version > shelf.popped => {
                shelf.popped = popped.version;
                shelf.durable = popped.durable;
                Standing::Raised
            }
            Some(_) => Standing::Unchanged,
            None => {
                let shelf = Shelf {
                    popped: popped.version,
                    durable: popped.durable,
                    entries: VecDeque::new(),
                };
                self.shelves.insert(tag, shelf);
                Standing::Unchanged
            }
        }
    }

    pub fn forget_version_before(&mut self, tag: u16, limit: Version) -> Removal {
        let entries = &mut self.shelves.entry(tag).or_default().entries;
        match entries.front().map(|entry| entry.version) {
            Some(oldest) if oldest < limit => {
                while entries
                    .pop_front_if(|entry| entry.version == oldest)
                    .is_some()
                {}
                Removal::Removed
            }
            _ => Removal::Finished,
        }
    }

    pub fn forget_block_before(&mut self, limit: Version) -> Removal {
        match self.blocks.versions.pop_front_if(|block| *block < limit) {
            Some(_) => Removal::Removed,
            None => Removal::Finished,
        }
    }

    pub fn popped_everywhere(&self) -> Popped {
        let lowest = |version: fn(&Shelf) -> Version| {
            self.shelves
                .values()
                .map(version)
                .fold(Version(i64::MAX), Version::min)
        };
        Popped {
            version: lowest(|shelf| shelf.popped),
            durable: lowest(|shelf| shelf.durable),
        }
    }

    pub fn excerpt(&self, tag: u16, begin: Version, end: Version) -> Excerpt {
        let shelf = self.shelves.get(&tag);
        let mut entries = shelf.into_iter().flat_map(|shelf| {
            let first = shelf.entries.partition_point(|entry| entry.version < begin);
            shelf.entries.range(first..)
        });
        let mut contents = Vec::new();
        let mut reached = None;
        let overflow = entries.find_map(|entry| self.copy(entry, &mut reached, &mut contents));
        Excerpt {
            contents,
            end: overflow.unwrap_or(end),
        }
    }

    fn copy(
        &self,
        entry: &Entry,
        reached: &mut Option<Version>,
        contents: &mut Vec<u8>,
    ) -> Option<Version> {
        let is_new = *reached != Some(entry.version);
        let is_full = contents.len() >= self.shape.full_reply_bytes;
        match (is_new && is_full, *reached) {
            (true, Some(reached)) => Some(Version(reached.0 + 1)),
            (true, None) => Some(Version(0)),
            (false, _) => {
                if is_new {
                    contents.extend(VERSION_HEADER.to_le_bytes());
                    contents.extend(entry.version.0.to_le_bytes());
                    *reached = Some(entry.version);
                }
                contents.extend(&entry.batch[entry.span.clone()]);
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored(commits: &[(i64, &[usize])]) -> Blocks {
        let mut blocks = Blocks::default();
        commits
            .iter()
            .for_each(|(version, sizes)| blocks.store(Version(*version), sizes, 100));
        blocks
    }

    #[test]
    fn a_commit_that_fits_shares_the_last_block() {
        let blocks = stored(&[(1, &[60]), (2, &[30]), (3, &[10])]);
        assert_eq!(blocks.versions, [Version(1), Version(2), Version(3)]);
        assert_eq!(blocks.room, 0);
    }

    #[test]
    fn a_commit_that_overflows_closes_the_block_first() {
        let blocks = stored(&[(1, &[60]), (2, &[30, 20])]);
        assert_eq!(blocks.versions, [Version(1), Version(2), Version(2)]);
        assert_eq!(blocks.room, 80);
    }

    #[test]
    fn a_large_commit_gets_one_block_for_all_that_remains() {
        let blocks = stored(&[(1, &[90]), (2, &[5, 70, 80])]);
        assert_eq!(blocks.versions, [Version(1), Version(2), Version(2)]);
        assert_eq!(blocks.room, 0);
    }

    #[test]
    fn a_block_stays_until_its_version_is_popped_everywhere() {
        let shape = Shape {
            block_bytes: 100,
            largest_message: 1000,
            full_reply_bytes: 100,
        };
        let mut ledger = Ledger::new(shape, 2);
        ledger.blocks.store(Version(5), &[60], 100);
        assert_eq!(ledger.forget_block_before(Version(5)), Removal::Finished);
        assert_eq!(ledger.forget_block_before(Version(6)), Removal::Removed);
        assert_eq!(ledger.forget_block_before(Version(6)), Removal::Finished);
    }
}
