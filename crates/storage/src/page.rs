use crate::{
    checksum::{self, Blocks, Checksum},
    location::Location,
};

pub const PAGE_SIZE: usize = 4096;
pub const HEADER_SIZE: usize = 36;
pub const PAYLOAD_SIZE: usize = PAGE_SIZE - HEADER_SIZE;

const MAGIC: u16 = 0x0fdb;
const DIGEST: usize = 0;
const DIGEST_TAIL: usize = 4;
const MAGIC_AT: usize = 8;
const VERSION_AT: usize = 10;
const SEQUENCE_AT: usize = 16;
const POPPED_AT: usize = 24;
const LENGTH_AT: usize = 32;

#[derive(Clone)]
#[repr(C, align(4096))]
pub struct Page([u8; PAGE_SIZE]);

impl From<[u8; PAGE_SIZE]> for Page {
    fn from(bytes: [u8; PAGE_SIZE]) -> Self {
        Self(bytes)
    }
}

impl Page {
    pub fn zeroed() -> Self {
        Self([0; PAGE_SIZE])
    }

    pub fn empty(checksum: Checksum, sequence: Location, popped: Location) -> Self {
        let mut page = Self::zeroed();
        page.put(MAGIC_AT, MAGIC.to_le_bytes());
        page.put(VERSION_AT, checksum.code().to_le_bytes());
        page.put(SEQUENCE_AT, sequence.0.to_le_bytes());
        page.put(POPPED_AT, popped.0.to_le_bytes());
        page
    }

    pub fn sequence(&self) -> Location {
        Location(i64::from_le_bytes(self.take(SEQUENCE_AT)))
    }

    pub fn popped(&self) -> Location {
        Location(i64::from_le_bytes(self.take(POPPED_AT)))
    }

    pub fn end(&self) -> Location {
        self.sequence().plus((HEADER_SIZE + self.length()) as i64)
    }

    pub fn payload(&self) -> &[u8] {
        &self.0[HEADER_SIZE..HEADER_SIZE + self.length().min(PAYLOAD_SIZE)]
    }

    pub fn room(&self) -> usize {
        PAYLOAD_SIZE.saturating_sub(self.length())
    }

    pub fn is_plausible(&self) -> bool {
        self.length() <= PAYLOAD_SIZE
    }

    pub fn is_intact(&self) -> bool {
        self.is_plausible()
            && Checksum::from_code(u16::from_le_bytes(self.take(VERSION_AT)))
                .is_some_and(|checksum| self.digest_matches(checksum))
    }

    pub fn append<'a>(&mut self, contents: &'a [u8]) -> &'a [u8] {
        let (accepted, rest) = contents.split_at(contents.len().min(self.room()));
        let start = HEADER_SIZE + self.length();
        self.0[start..start + accepted.len()].copy_from_slice(accepted);
        let length = (self.length() + accepted.len()) as u32;
        self.put(LENGTH_AT, length.to_le_bytes());
        rest
    }

    pub fn seal(&mut self) {
        match Checksum::from_code(u16::from_le_bytes(self.take(VERSION_AT))) {
            Some(Checksum::Crc32c) => {
                let digest = checksum::crc32c(&self.0[DIGEST_TAIL..]);
                self.put(DIGEST, digest.to_le_bytes());
            }
            Some(Checksum::Lookup3) => self.put(DIGEST, self.lookup3().to_le_bytes()),
            Some(Checksum::Xxh3) | None => {
                let digest = checksum::xxh3(&self.0[MAGIC_AT..]);
                self.put(DIGEST, digest.to_le_bytes());
            }
        }
    }

    pub fn seal_popped(&mut self, popped: Location) {
        self.put(POPPED_AT, popped.0.to_le_bytes());
        self.seal();
    }

    pub fn as_bytes(&self) -> &[u8; PAGE_SIZE] {
        &self.0
    }

    fn digest_matches(&self, checksum: Checksum) -> bool {
        match checksum {
            Checksum::Crc32c => {
                u32::from_le_bytes(self.take(DIGEST)) == checksum::crc32c(&self.0[DIGEST_TAIL..])
            }
            Checksum::Lookup3 => {
                let expected = [self.lookup3(), u64::from(MAGIC)];
                [DIGEST, MAGIC_AT].map(|at| u64::from_le_bytes(self.take(at))) == expected
            }
            Checksum::Xxh3 => {
                u64::from_le_bytes(self.take(DIGEST)) == checksum::xxh3(&self.0[MAGIC_AT..])
            }
        }
    }

    fn lookup3(&self) -> u64 {
        Blocks::of(&self.0[SEQUENCE_AT..])
            .expect("a page holds whole hash blocks")
            .lookup3()
    }

    fn length(&self) -> usize {
        u32::from_le_bytes(self.take(LENGTH_AT)) as usize
    }

    fn take<const N: usize>(&self, at: usize) -> [u8; N] {
        *self.0[at..]
            .first_chunk()
            .expect("header fields lie inside the page")
    }

    fn put<const N: usize>(&mut self, at: usize, field: [u8; N]) {
        self.0[at..at + N].copy_from_slice(&field);
    }
}
