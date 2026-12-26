use bytes::Bytes;
use crustacean_core::{chained::ChainedMap, error::ErrorCode, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{
    change::{Change, Kind},
    database::Row,
    file::logs::hashed,
    restore::block::Texts,
};

const OLDEST_PROTOCOL: u64 = 0x0fdb_00a2_0009_0001;
const OBSOLETE: Fault = Fault::genuine(ErrorCode(2100));
const HEADER_BYTES: usize = 12;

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

pub struct Chunks {
    chain: Chain,
    text: Vec<u8>,
    rows: Vec<Row>,
}

impl Chunks {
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

    pub fn into_rows(self) -> Vec<Row> {
        self.rows
    }

    pub fn changes(&self) -> Result<Option<Vec<Change>>, Fault> {
        match self.chain {
            Chain::Broken | Chain::Next(0) => Ok(None),
            Chain::Next(_) => {
                let mut texts = Texts::new(Bytes::copy_from_slice(&self.text));
                let told = match texts.little_u64()? {
                    ..=OLDEST_PROTOCOL => Err(OBSOLETE),
                    _ => texts.little_u32(),
                }?;
                let is_whole = told as usize == self.text.len() - HEADER_BYTES;
                is_whole.then(|| Self::read(texts)).transpose()
            }
        }
    }

    fn read(mut texts: Texts) -> Result<Vec<Change>, Fault> {
        let mut changes = Vec::new();
        while !texts.is_empty() {
            let kind = Kind(texts.little_u32()? as u8);
            let first = texts.little_u32()? as usize;
            let second = texts.little_u32()? as usize;
            changes.push(Change {
                kind,
                first: texts.take(first)?,
                second: texts.take(second)?,
            });
        }
        Ok(changes)
    }
}

pub struct Versions {
    block_versions: i64,
    chunks: ChainedMap<i64, Chunks>,
}

impl Versions {
    pub fn new(block_versions: i64) -> Self {
        Self {
            block_versions,
            chunks: ChainedMap::default(),
        }
    }

    pub fn add(&mut self, row: Row) -> Result<(), Fault> {
        let Place { version, chunk } = Place::of(&row.key, self.block_versions)?;
        if !self.chunks.contains(&version) {
            self.chunks.insert(version, Chunks::new());
        }
        if let Some(chunks) = self.chunks.get_mut(&version) {
            chunks.push(chunk, row);
        }
        Ok(())
    }

    pub fn iter(&self) -> impl Iterator<Item = (Version, &Chunks)> {
        let chunks = self.chunks.iter();
        chunks.map(|(version, chunks)| (Version(*version), chunks))
    }

    pub fn remove(&mut self, Version(version): Version) -> Option<Chunks> {
        self.chunks.remove(&version)
    }
}
