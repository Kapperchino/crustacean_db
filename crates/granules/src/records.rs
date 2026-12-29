use bytes::Bytes;
use crustacean_backup::{
    uid::Uid,
    wire::{Reader, Writer},
};
use crustacean_blob::{
    evaluation::Stamp,
    inheritance::Stage,
    lineage::{Ancestor, GranuleId, Record},
    selection::Placed,
};
use crustacean_cipher::key::{Details, Salt, Seal};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_encryption::key::{CheckValue, DomainId, KeyId};
use crustacean_runtime::fault::Fault;

pub const MAPPING: &[u8] = b"\xff\x02/bgm/";
pub const FORCE_PURGED: &[u8] = b"\xff\x02/bgpforce/";
pub const MANAGER_EPOCH: &[u8] = b"\xff\x02/blobManagerEpoch";
pub const LAST_KEY: Version = Version(i64::MAX);

const FILES: &[u8] = b"\xff\x02/bgf/";
const LOCKS: &[u8] = b"\xff\x02/bgl/";
const SPLITS: &[u8] = b"\xff\x02/bgs/";
const HISTORY: &[u8] = b"\xff\x02/bgh/";
const WORKERS: &[u8] = b"\xff\x02/bwList/";
const AFFINITIES: &[u8] = b"\xff\x02/bwa/";

pub const PROTOCOL: u64 = 0x0FDB_00B0_7101_0000;
const SIZED_FILES: u64 = 0x0FDB_00B0_7200_0000;
const STAMP: [u8; 10] = [0; 10];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Snapshot,
    Delta,
}

impl Kind {
    fn tag(self) -> u8 {
        match self {
            Self::Snapshot => b'S',
            Self::Delta => b'D',
        }
    }

    fn from_tag(tag: u8) -> Result<Self, Fault> {
        match tag {
            b'S' => Ok(Self::Snapshot),
            b'D' => Ok(Self::Delta),
            _ => Err(Fault::violated(
                "a granule file is a snapshot or a delta file",
            )),
        }
    }

    pub fn suffix(self) -> &'static str {
        match self {
            Self::Snapshot => ".snapshot",
            Self::Delta => ".delta",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sizing {
    Stored,
    Logical,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CipherNote {
    pub text: Seal,
    pub header: Seal,
    pub vector: Bytes,
}

fn i64_of(reader: &mut Reader) -> Result<i64, Fault> {
    reader.u64().map(|number| number as i64)
}

fn write_seal(writer: Writer, seal: &Seal) -> Writer {
    writer
        .u64(seal.details.domain.0 as u64)
        .u64(seal.details.key.0)
        .bytes(&seal.check.0.to_le_bytes())
        .u64(seal.details.salt.0)
}

fn read_seal(reader: &mut Reader) -> Result<Seal, Fault> {
    let domain = DomainId(i64_of(reader)?);
    let key = KeyId(reader.u64()?);
    let check = CheckValue(reader.array().map(u32::from_le_bytes)?);
    let salt = Salt(reader.u64()?);
    Ok(Seal {
        details: Details { domain, key, salt },
        check,
    })
}

impl CipherNote {
    fn write(&self, writer: Writer) -> Writer {
        write_seal(write_seal(writer, &self.text), &self.header).text(&self.vector)
    }

    fn read(reader: &mut Reader) -> Result<Self, Fault> {
        Ok(Self {
            text: read_seal(reader)?,
            header: read_seal(reader)?,
            vector: Bytes::copy_from_slice(reader.text()?),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredFile {
    pub version: Version,
    pub name: Bytes,
    pub offset: i64,
    pub length: i64,
    pub whole_length: i64,
    pub logical_bytes: i64,
    pub cipher: Option<CipherNote>,
}

impl StoredFile {
    pub fn whole(
        version: Version,
        name: Bytes,
        length: usize,
        logical_bytes: usize,
        cipher: Option<CipherNote>,
    ) -> Self {
        Self {
            version,
            name,
            offset: 0,
            length: length as i64,
            whole_length: length as i64,
            logical_bytes: logical_bytes as i64,
            cipher,
        }
    }

    pub fn extension(version: Version) -> Self {
        Self::whole(version, Bytes::new(), 0, 0, None)
    }

    pub fn placed(&self) -> Placed {
        Placed {
            version: self.version,
            length: self.length,
        }
    }

    pub fn placed_logically(&self) -> Placed {
        Placed {
            version: self.version,
            length: self.logical_bytes,
        }
    }

    pub fn encoded(&self, sizing: Sizing) -> Bytes {
        let protocol = match sizing {
            Sizing::Stored => PROTOCOL,
            Sizing::Logical => SIZED_FILES,
        };
        let writer = Writer::default()
            .u64(protocol)
            .text(&self.name)
            .u64(self.offset as u64)
            .u64(self.length as u64)
            .u64(self.whole_length as u64);
        let writer = match &self.cipher {
            Some(cipher) => cipher.write(writer.bytes(&[1])),
            None => writer.bytes(&[0]),
        };
        match sizing {
            Sizing::Stored => writer.finish(),
            Sizing::Logical => writer.u64(self.logical_bytes as u64).finish(),
        }
    }

    pub fn decoded(version: Version, stored: &[u8]) -> Result<Self, Fault> {
        let mut reader = Reader::new(stored);
        let protocol = reader.u64()?;
        let name = Bytes::copy_from_slice(reader.text()?);
        let offset = i64_of(&mut reader)?;
        let length = i64_of(&mut reader)?;
        let whole_length = i64_of(&mut reader)?;
        let cipher = match reader.array()? {
            [0] => None,
            [_] => Some(CipherNote::read(&mut reader)?),
        };
        let logical_bytes = match protocol {
            SIZED_FILES.. => i64_of(&mut reader)?,
            _ => length,
        };
        Ok(Self {
            version,
            name,
            offset,
            length,
            whole_length,
            logical_bytes,
            cipher,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileKey {
    pub granule: GranuleId,
    pub version: Version,
    pub kind: Kind,
}

pub fn identified(prefix: &[u8], ids: &[GranuleId]) -> Bytes {
    ids.iter()
        .flat_map(|id| id.0)
        .fold(Writer::starting_with(prefix), Writer::u64)
        .finish()
}

pub fn id_of(reader: &mut Reader) -> Result<GranuleId, Fault> {
    Ok(GranuleId([reader.u64()?, reader.u64()?]))
}

pub fn after<'a>(prefix: &[u8], key: &'a [u8]) -> Result<Reader<'a>, Fault> {
    key.strip_prefix(prefix)
        .map(Reader::new)
        .ok_or_else(|| Fault::violated("a granule record lies in its section"))
}

fn ascending_version(reader: &mut Reader) -> Result<Version, Fault> {
    reader.array().map(i64::from_be_bytes).map(Version)
}

impl FileKey {
    pub fn encoded(&self) -> Bytes {
        Writer::starting_with(&identified(FILES, &[self.granule]))
            .bytes(&self.version.0.to_be_bytes())
            .bytes(&[self.kind.tag()])
            .finish()
    }

    pub fn decoded(key: &[u8]) -> Result<Self, Fault> {
        let mut reader = after(FILES, key)?;
        Ok(Self {
            granule: id_of(&mut reader)?,
            version: ascending_version(&mut reader)?,
            kind: Kind::from_tag(reader.array::<1>()?[0])?,
        })
    }

    pub fn all_of(granule: GranuleId) -> KeyRange {
        KeyRange::starting_with(identified(FILES, &[granule]))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lease {
    pub stamp: Stamp,
    pub granule: GranuleId,
}

impl Lease {
    pub fn key(range: &KeyRange) -> Bytes {
        Writer::starting_with(LOCKS).range(range).finish()
    }

    pub fn encoded(&self) -> Bytes {
        let [first, second] = self.granule.0;
        Writer::default()
            .u64(PROTOCOL)
            .u64(self.stamp.epoch as u64)
            .u64(self.stamp.seqno as u64)
            .u64(first)
            .u64(second)
            .finish()
    }

    pub fn decoded(stored: &[u8]) -> Result<Self, Fault> {
        let mut reader = Reader::versioned(stored)?;
        Ok(Self {
            stamp: Stamp {
                epoch: i64_of(&mut reader)?,
                seqno: i64_of(&mut reader)?,
            },
            granule: id_of(&mut reader)?,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SplitKey {
    pub parent: GranuleId,
    pub child: GranuleId,
}

impl SplitKey {
    pub fn encoded(&self) -> Bytes {
        identified(SPLITS, &[self.parent, self.child])
    }

    pub fn decoded(key: &[u8]) -> Result<Self, Fault> {
        let mut reader = after(SPLITS, key)?;
        Ok(Self {
            parent: id_of(&mut reader)?,
            child: id_of(&mut reader)?,
        })
    }

    pub fn all_of(parent: GranuleId) -> KeyRange {
        KeyRange::starting_with(identified(SPLITS, &[parent]))
    }
}

pub fn stamped_last(writer: Writer) -> Bytes {
    let contents = writer.finish();
    Writer::starting_with(&contents)
        .bytes(&STAMP)
        .i32(contents.len() as i32)
        .finish()
}

pub fn encoded_stage(stage: u32) -> Bytes {
    stamped_last(Writer::default().u64(PROTOCOL).i32(stage as i32))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Inheritance {
    pub stage: Stage,
    pub since: Version,
}

impl Inheritance {
    pub fn decoded(stored: &[u8]) -> Result<Self, Fault> {
        let mut reader = Reader::versioned(stored)?;
        let stage = Stage::new(reader.i32()? as u32).map_err(Fault::genuine)?;
        Ok(Self {
            stage,
            since: ascending_version(&mut reader)?,
        })
    }
}

pub fn history_key(range: &KeyRange, version: Version) -> Bytes {
    Writer::starting_with(HISTORY)
        .range(range)
        .bytes(&version.0.to_be_bytes())
        .finish()
}

pub fn history_of(range: &KeyRange) -> Result<KeyRange, Fault> {
    KeyRange::new(history_key(range, Version(0)), history_key(range, LAST_KEY))
        .map_err(Fault::genuine)
}

pub fn every_file() -> KeyRange {
    KeyRange::starting_with(Bytes::from_static(FILES))
}

pub fn every_history() -> KeyRange {
    KeyRange::starting_with(Bytes::from_static(HISTORY))
}

pub fn decoded_history_key(key: &[u8]) -> Result<Ancestor, Fault> {
    let mut reader = after(HISTORY, key)?;
    Ok(Ancestor {
        range: reader.range()?,
        since: ascending_version(&mut reader)?,
    })
}

pub fn encoded_history(id: GranuleId, parents: &[Ancestor]) -> Bytes {
    let [first, second] = id.0;
    let boundaries = parents.first().map(|parent| parent.range.begin());
    let boundaries: Vec<&Bytes> = boundaries
        .into_iter()
        .chain(parents.iter().map(|parent| parent.range.end()))
        .collect();
    let writer = Writer::default()
        .u64(PROTOCOL)
        .u64(first)
        .u64(second)
        .i32(boundaries.len() as i32);
    let writer = boundaries
        .into_iter()
        .fold(writer, |writer, boundary| writer.text(boundary));
    parents
        .iter()
        .fold(writer.i32(parents.len() as i32), |writer, parent| {
            writer.version(parent.since)
        })
        .finish()
}

pub fn decoded_history(born: Ancestor, stored: &[u8]) -> Result<Record, Fault> {
    let mut reader = Reader::versioned(stored)?;
    let id = id_of(&mut reader)?;
    let boundaries = (0..reader.i32()?)
        .map(|_| reader.text().map(Bytes::copy_from_slice))
        .collect::<Result<Vec<_>, _>>()?;
    let versions = (0..reader.i32()?)
        .map(|_| reader.version())
        .collect::<Result<Vec<_>, _>>()?;
    Record::new(id, born, &boundaries, &versions).map_err(Fault::genuine)
}

pub fn encoded_owner(worker: Uid) -> Bytes {
    worker.write(Writer::default().u64(PROTOCOL)).finish()
}

pub fn decoded_owner(stored: &[u8]) -> Result<Uid, Fault> {
    Uid::read(&mut Reader::versioned(stored)?)
}

pub fn encoded_epoch(epoch: i64) -> Bytes {
    Writer::default().u64(PROTOCOL).u64(epoch as u64).finish()
}

pub fn decoded_epoch(stored: &[u8]) -> Result<i64, Fault> {
    i64_of(&mut Reader::versioned(stored)?)
}

pub fn worker_key(worker: Uid) -> Bytes {
    worker.write(Writer::starting_with(WORKERS)).finish()
}

pub fn affinity_key(worker: Uid) -> Bytes {
    worker.write(Writer::starting_with(AFFINITIES)).finish()
}

pub fn feed_key(granule: GranuleId) -> Bytes {
    identified(&[], &[granule])
}
