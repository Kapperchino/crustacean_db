use bytes::Bytes;
use crustacean_core::{tag::Tag, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{identity::Id, reasons::INCOMPATIBLE_RELEASE};

const FLAGS: u64 = 0xf000_0000_0000_0000;
const READABLE: std::ops::Range<u64> = 0x0fdb_00a2_0006_0001..0x0fdb_00b0_7500_0000;

pub const TAG_LOCALITY: u64 = 0x0fdb_00a5_6001_0000;
pub const PLAIN_PLACEMENT: u64 = 0x0fdb_00b0_6201_0001;
pub const SERVER_TAG: u64 = 0x0fdb_00b0_6201_0001;
pub const DATACENTER_REPLICAS: u64 = 0x0fdb_00b0_6201_0001;
pub const TAGGED_PLACEMENT: u64 = 0x0fdb_00b0_6301_0000;
pub const LOCATED_PLACEMENT: u64 = 0x0fdb_00b0_7200_0000;

pub struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    pub fn new(value: &'a [u8]) -> Self {
        Self(value)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn take<const N: usize>(&mut self) -> &'a [u8; N] {
        let (taken, rest) = self.0.split_first_chunk().expect("the value is complete");
        self.0 = rest;
        taken
    }

    pub fn release(&mut self) -> Result<u64, Fault> {
        let release = u64::from_le_bytes(*self.take()) & !FLAGS;
        let readable = READABLE.contains(&release).then_some(release);
        readable.ok_or(Fault::genuine(INCOMPATIBLE_RELEASE))
    }

    pub fn count(&mut self) -> usize {
        u32::from_le_bytes(*self.take()) as usize
    }

    pub fn short(&mut self) -> i16 {
        i16::from_le_bytes(*self.take())
    }

    pub fn byte(&mut self) -> i8 {
        i8::from_le_bytes(*self.take())
    }

    pub fn number(&mut self) -> i32 {
        i32::from_le_bytes(*self.take())
    }

    pub fn version(&mut self) -> Version {
        Version(i64::from_le_bytes(*self.take()))
    }

    pub fn text(&mut self) -> Bytes {
        let length = self.count();
        let (text, rest) = self.0.split_at(length);
        self.0 = rest;
        Bytes::copy_from_slice(text)
    }

    pub fn optional_text(&mut self) -> Option<Bytes> {
        (self.byte() != 0).then(|| self.text())
    }

    pub fn id(&mut self) -> Id {
        Id::decoded(self.take())
    }

    pub fn ids(&mut self) -> Vec<Id> {
        (0..self.count()).map(|_| self.id()).collect()
    }

    pub fn tag(&mut self) -> Tag {
        Tag::from(*self.take::<{ Tag::ENCODED_SIZE }>())
    }

    pub fn tags(&mut self) -> Vec<Tag> {
        (0..self.count()).map(|_| self.tag()).collect()
    }
}

pub struct Writer(Vec<u8>);

impl Writer {
    pub fn new(release: u64) -> Self {
        Self(release.to_le_bytes().to_vec())
    }

    pub fn bare() -> Self {
        Self(Vec::new())
    }

    pub fn optional_text(self, text: Option<&Bytes>) -> Self {
        match text {
            None => self.with(&[0]),
            Some(text) => self.with(&[1]).count(text.len()).with(text),
        }
    }

    fn count(self, count: usize) -> Self {
        self.with(&(count as u32).to_le_bytes())
    }

    pub fn with(mut self, encoded: &[u8]) -> Self {
        self.0.extend_from_slice(encoded);
        self
    }

    pub fn id(self, id: Id) -> Self {
        self.with(&id.encoded())
    }

    pub fn ids(self, ids: &[Id]) -> Self {
        ids.iter()
            .fold(self.count(ids.len()), |writer, id| writer.id(*id))
    }

    pub fn tag(self, tag: Tag) -> Self {
        self.with(&tag.encoded())
    }

    pub fn tags(self, tags: &[Tag]) -> Self {
        tags.iter()
            .fold(self.count(tags.len()), |writer, tag| writer.tag(*tag))
    }

    pub fn finish(self) -> Bytes {
        self.0.into()
    }
}
