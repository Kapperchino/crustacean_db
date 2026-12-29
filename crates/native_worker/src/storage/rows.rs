use bytes::Bytes;
use crustacean_core::{
    key::{KeyRange, prefixed},
    version::Version,
};
use crustacean_wire::uid::Uid;

pub const FORMAT: &[u8] = b"\xff\xffFormat";
pub const ID: &[u8] = b"\xff\xffID";
pub const PARTNER_ID: &[u8] = b"\xff\xfftssPairID";
pub const TESTING_ID: &[u8] = b"\xff\xffssWithTSSPairID";
pub const QUARANTINE: &[u8] = b"\xff\xfftssQ";
pub const VERSION: &[u8] = b"\xff\xffVersion";
pub const LOG_PROTOCOL: &[u8] = b"\xff\xffLogProtocol";
pub const PRIMARY_LOCALITY: &[u8] = b"\xff\xffPrimaryLocality";

const CURRENT: &[u8] = b"FoundationDB/StorageServer/1/4";
const OLDEST_READABLE: &[u8] = b"FoundationDB/StorageServer/1/2";
const PHYSICAL_SHARDS: &[u8] = b"FoundationDB/StorageServer/1/5";
const UNREADABLE: &[u8] = b"FoundationDB/StorageServer/1/6";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Ranges,
    PhysicalShards,
    Unknown,
}

impl Format {
    pub fn text(self) -> &'static [u8] {
        match self {
            Self::PhysicalShards => PHYSICAL_SHARDS,
            Self::Ranges | Self::Unknown => CURRENT,
        }
    }
}

impl From<&[u8]> for Format {
    fn from(text: &[u8]) -> Self {
        match text {
            PHYSICAL_SHARDS => Self::PhysicalShards,
            text if (OLDEST_READABLE..UNREADABLE).contains(&text) => Self::Ranges,
            _ => Self::Unknown,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Book {
    Assigned,
    Available,
    Sample,
    SampledSample,
    Feeds,
    Tenants,
}

impl Book {
    pub fn prefix(self) -> Bytes {
        Bytes::from_static(match self {
            Self::Assigned => b"\xff\xffShardAssigned/",
            Self::Available => b"\xff\xffShardAvailable/",
            Self::Sample => b"\xff\xffBS/",
            Self::SampledSample => b"\xff\xffBS/\xff\xffBS/",
            Self::Feeds => b"\xff\xffCF/",
            Self::Tenants => b"\xff\xffTM/",
        })
    }

    pub fn row(self, key: &Bytes) -> Bytes {
        prefixed(&self.prefix(), key)
    }

    pub fn within(self, range: &KeyRange) -> KeyRange {
        range.prefixed(&self.prefix())
    }

    pub fn whole(self) -> KeyRange {
        let prefix = self.prefix();
        let mut end = prefix.to_vec();
        if let Some(last) = end.last_mut() {
            *last += 1;
        }
        KeyRange::new(prefix, end.into()).expect("a book ends after its beginning")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flag {
    Set,
    Unset,
}

impl Flag {
    pub fn text(self) -> &'static [u8] {
        match self {
            Self::Set => b"1",
            Self::Unset => b"0",
        }
    }
}

pub fn number(number: i64) -> [u8; 8] {
    number.to_le_bytes()
}

pub fn read_number(text: &[u8]) -> Option<i64> {
    text.try_into().ok().map(i64::from_le_bytes)
}

pub fn read_version(text: &[u8]) -> Option<Version> {
    read_number(text).map(Version)
}

pub fn identity(id: Uid) -> [u8; 16] {
    let mut text = [0; 16];
    text[..8].copy_from_slice(&id.first.to_le_bytes());
    text[8..].copy_from_slice(&id.second.to_le_bytes());
    text
}

pub fn read_identity(text: &[u8]) -> Option<Uid> {
    let (first, second) = text.split_at_checked(8)?;
    Some(Uid {
        first: read_number(first)? as u64,
        second: read_number(second)? as u64,
    })
}
