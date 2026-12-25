use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Protocol(u64);

impl Protocol {
    pub const TAG_LOCALITY: Self = Self(0x0FDB00A560010000);
    pub const TAGGED_SHARDS: Self = Self(0x0FDB00B063010000);
    pub const IDENTIFIED_SHARDS: Self = Self(0x0FDB00B072000000);

    const NUMBER: u64 = 0x0FFFFFFFFFFFFFFF;
}

pub struct Fields<'a> {
    protocol: Protocol,
    rest: &'a [u8],
}

impl<'a> Fields<'a> {
    pub fn versioned(value: &'a [u8]) -> Self {
        let (protocol, rest) = value
            .split_first_chunk()
            .expect("a versioned value starts with its protocol version");
        Self {
            protocol: Protocol(u64::from_le_bytes(*protocol) & Protocol::NUMBER),
            rest,
        }
    }

    pub fn protocol(&self) -> Protocol {
        self.protocol
    }

    pub fn take<const LENGTH: usize>(&mut self) -> [u8; LENGTH] {
        let (field, rest) = self
            .rest
            .split_first_chunk()
            .expect("a value holds all of its fields");
        self.rest = rest;
        *field
    }

    pub fn count(&mut self) -> usize {
        u32::from_le_bytes(self.take()) as usize
    }

    pub fn text(&mut self) -> &'a [u8] {
        let length = self.count();
        let (text, rest) = self.rest.split_at(length);
        self.rest = rest;
        text
    }

    pub fn range(&mut self) -> Result<KeyRange, ErrorCode> {
        let (begin, end) = (self.text(), self.text());
        let (begin, end) = match (begin.split_last(), end.is_empty()) {
            (Some((_, single)), true) => (single, begin),
            (None, _) | (_, false) => (begin, end),
        };
        KeyRange::new(Bytes::copy_from_slice(begin), Bytes::copy_from_slice(end))
    }

    pub fn list<T: From<[u8; LENGTH]>, const LENGTH: usize>(&mut self) -> Vec<T> {
        (0..self.count()).map(|_| T::from(self.take())).collect()
    }
}
