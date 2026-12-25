use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::fault::Fault;

use crate::messages::Moment;

pub const CORRUPTED: Fault = Fault::genuine(ErrorCode(2362));
pub const UNSUPPORTED: Fault = Fault::genuine(ErrorCode(2367));
pub const BAD_READ: Fault = Fault::genuine(ErrorCode(2368));
pub const BAD_PADDING: Fault = Fault::genuine(ErrorCode(2369));

const PARTITIONED: u32 = 4110;
const LEGACY: u32 = 2001;
const PADDING: u8 = 0xff;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub at: Moment,
    pub text: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub key: Bytes,
    pub value: Bytes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Damage {
    pub fault: Fault,
    pub offset: usize,
}

pub struct Texts {
    rest: Bytes,
    offset: usize,
}

impl Texts {
    pub fn new(contents: Bytes) -> Self {
        Self {
            rest: contents,
            offset: 0,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }

    pub fn take(&mut self, length: usize) -> Result<Bytes, Fault> {
        self.offset += length;
        match length <= self.rest.len() {
            true => Ok(self.rest.split_to(length)),
            false => Err(CORRUPTED),
        }
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], Fault> {
        self.take(N)
            .map(|taken| std::array::from_fn(|index| taken[index]))
    }

    pub fn little_u32(&mut self) -> Result<u32, Fault> {
        self.array().map(u32::from_le_bytes)
    }

    pub fn little_u64(&mut self) -> Result<u64, Fault> {
        self.array().map(u64::from_le_bytes)
    }

    pub fn big_u32(&mut self) -> Result<u32, Fault> {
        self.array().map(u32::from_be_bytes)
    }

    pub fn big_u64(&mut self) -> Result<u64, Fault> {
        self.array().map(u64::from_be_bytes)
    }

    pub fn big_text(&mut self) -> Result<Bytes, Fault> {
        let length = self.big_u32()?;
        self.take(length as usize)
    }

    pub fn is_padding(&self) -> bool {
        self.rest.first().is_none_or(|byte| *byte == PADDING)
    }

    pub fn is_only_padding(&self) -> bool {
        self.rest.iter().all(|byte| *byte == PADDING)
    }

    pub fn offset(&self) -> usize {
        self.offset
    }

    pub fn rest(&self) -> Bytes {
        self.rest.clone()
    }
}

fn read_records<T>(
    texts: &mut Texts,
    format: u32,
    read: impl Fn(&mut Texts) -> Result<T, Fault>,
) -> Result<Vec<T>, Fault> {
    let mut records = Vec::new();
    match texts.little_u32()? == format {
        false => Err(UNSUPPORTED),
        true => {
            while !texts.is_padding() {
                records.push(read(texts)?);
            }
            match texts.is_only_padding() {
                true => Ok(records),
                false => Err(BAD_PADDING),
            }
        }
    }
}

fn records<T>(
    block: Bytes,
    format: u32,
    read: impl Fn(&mut Texts) -> Result<T, Fault>,
) -> Result<Vec<T>, Damage> {
    let mut texts = Texts::new(block);
    read_records(&mut texts, format, read).map_err(|fault| Damage {
        fault,
        offset: texts.offset,
    })
}

pub fn partitioned(block: Bytes) -> Result<Vec<Record>, Damage> {
    records(block, PARTITIONED, |texts| {
        Ok(Record {
            at: Moment {
                version: Version(texts.big_u64()? as i64),
                sub: texts.big_u32()?,
            },
            text: texts.big_text()?,
        })
    })
}

pub fn legacy(block: Bytes) -> Result<Vec<Entry>, Damage> {
    records(block, LEGACY, |texts| {
        Ok(Entry {
            key: texts.big_text()?,
            value: texts.big_text()?,
        })
    })
}
