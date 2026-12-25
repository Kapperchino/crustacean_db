use std::{
    collections::{BTreeMap, btree_map::Entry},
    ops::Bound,
};

use bytes::{Bytes, BytesMut};
use crustacean_core::{key::KeyRange, version::Version};

use crate::window::{Placement, Trace, Window};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Written {
    Set { key: Bytes, value: Bytes },
    Clear(KeyRange),
}

impl Written {
    pub fn payload(&self) -> usize {
        match self {
            Self::Set { key, value } => key.len() + value.len(),
            Self::Clear(range) => range.begin().len() + range.end().len(),
        }
    }

    pub fn apply(&self, window: &mut Window) -> Placement {
        match self {
            Self::Set { key, value } => window.set(key.clone(), value.clone()),
            Self::Clear(range) => {
                window.clear(range);
                Placement::Beside
            }
        }
    }

    fn retire(&self, window: &mut Window, durable: Version) {
        match self {
            Self::Set { key, .. } => window.retire(key, Trace::Set, durable),
            Self::Clear(range) => window.retire(range.begin(), Trace::Clear, durable),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Page {
    Fresh,
    Continued,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retired {
    pub writes: usize,
    pub payload: usize,
}

pub struct Journal {
    pages: BTreeMap<Version, Vec<Written>>,
    chunk: BytesMut,
}

impl Default for Journal {
    fn default() -> Self {
        Self {
            pages: BTreeMap::new(),
            chunk: BytesMut::with_capacity(Self::CHUNK_BYTES),
        }
    }
}

impl Journal {
    const CHUNK_BYTES: usize = 1 << 16;

    pub fn open(&mut self, version: Version) -> Page {
        match self.pages.entry(version) {
            Entry::Occupied(_) => Page::Continued,
            Entry::Vacant(page) => {
                page.insert(Vec::new());
                Page::Fresh
            }
        }
    }

    pub fn set(&mut self, version: Version, key: &[u8], value: &[u8]) -> &Written {
        let (key, value) = (self.store(key), self.store(value));
        self.append(version, Written::Set { key, value })
    }

    pub fn clear(&mut self, version: Version, begin: &[u8], end: &[u8]) -> &Written {
        let (begin, end) = (self.store(begin), self.store(end));
        let range = KeyRange::new(begin, end).expect("cleared ranges are ordered");
        self.append(version, Written::Clear(range))
    }

    fn store(&mut self, text: &[u8]) -> Bytes {
        self.chunk.extend_from_slice(text);
        self.chunk.split().freeze()
    }

    fn append(&mut self, version: Version, written: Written) -> &Written {
        self.pages
            .get_mut(&version)
            .expect("the version was opened")
            .push_mut(written)
    }

    pub fn last_written(&self, version: Version) -> Option<&Written> {
        self.pages.get(&version)?.last()
    }

    pub fn first_version(&self) -> Option<Version> {
        self.pages.first_key_value().map(|(version, _)| *version)
    }

    pub fn next_version(&self, after: Version) -> Option<Version> {
        self.pages
            .range((Bound::Excluded(after), Bound::Unbounded))
            .next()
            .map(|(version, _)| *version)
    }

    pub fn written(&self, version: Version) -> &[Written] {
        self.pages.get(&version).map_or(&[], Vec::as_slice)
    }

    pub fn retire_first(&mut self, window: &mut Window) -> Retired {
        let (version, page) = self
            .pages
            .pop_first()
            .expect("a version is retired once it is durable");
        page.iter()
            .for_each(|written| written.retire(window, version));
        Retired {
            writes: page.len(),
            payload: page.iter().map(Written::payload).sum(),
        }
    }
}
