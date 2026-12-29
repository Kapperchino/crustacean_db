use std::ops::Range;

use crustacean_runtime::fault::Fault;
use xxhash_rust::xxh3::{xxh3_64, xxh3_64_with_seed};

use crate::{
    faults,
    ids::{PageId, Version},
    page::{Page, XorKey},
};

const HEADER_VERSION: u8 = 1;
const HEADER_VERSION_AT: usize = 0;
const ENCODING_AT: usize = 1;
const ENCODING_HEADER_AT: usize = 2;
const PAYLOAD_AT: usize = 3;
const PAGE_KIND_AT: usize = 4;
const PAGE_DETAIL_AT: usize = 5;
const PAGE_FORMAT_AT: usize = 6;
const DIGEST_AT: usize = 7;
const PAGE_ID_AT: usize = 15;
const LOGICAL_ID_AT: usize = 19;
const PARENT_ID_AT: usize = 23;
const WRITE_TIME_AT: usize = 27;
const WRITE_VERSION_AT: usize = 35;
const ENCODING_HEADER: usize = 43;
const DIGEST_BYTES: usize = 8;
const LONGEST_HEADER: usize = u8::MAX as usize;

pub const PLAIN_OVERHEAD: usize = ENCODING_HEADER + DIGEST_BYTES;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Header,
    Node,
    WideNode,
    StandaloneQueue,
    ExtentQueue,
}

impl Kind {
    fn code(self) -> u8 {
        match self {
            Self::Header => 0,
            Self::Node => 2,
            Self::WideNode => 3,
            Self::StandaloneQueue => 4,
            Self::ExtentQueue => 5,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Encoding(pub u8);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scheme {
    Digest,
    Xor,
    Cipher,
}

impl Encoding {
    pub const PLAIN: Self = Self(0);

    pub fn scheme(self) -> Result<Scheme, Fault> {
        match self.0 {
            0 => Ok(Scheme::Digest),
            1 => Ok(Scheme::Xor),
            2 | 3 => Ok(Scheme::Cipher),
            _ => Err(faults::UNSUPPORTED_ENCODING),
        }
    }

    pub fn hides_payload(self) -> bool {
        matches!(self.scheme(), Ok(Scheme::Xor | Scheme::Cipher))
    }
}

fn field<const N: usize>(bytes: &[u8], at: usize) -> [u8; N] {
    *bytes[at..]
        .first_chunk()
        .expect("header fields lie inside the page")
}

fn put<const N: usize>(bytes: &mut [u8], at: usize, field: [u8; N]) {
    bytes[at..at + N].copy_from_slice(&field);
}

pub struct Envelope<'a>(&'a [u8]);

impl<'a> Envelope<'a> {
    pub fn of(page: &'a [u8]) -> Result<Self, Fault> {
        match page[HEADER_VERSION_AT] {
            HEADER_VERSION => Ok(Self(page)),
            _ => Err(faults::UNSUPPORTED_HEADER),
        }
    }

    pub fn encoding(&self) -> Encoding {
        Encoding(self.0[ENCODING_AT])
    }

    pub fn page_id(&self) -> PageId {
        PageId(u32::from_le_bytes(field(self.0, PAGE_ID_AT)))
    }

    pub fn payload(&self) -> &'a [u8] {
        &self.0[payload_start(self.0)..]
    }

    pub fn verify_header(&self, id: PageId) -> Result<(), Fault> {
        let written = u64::from_le_bytes(field(self.0, DIGEST_AT));
        match (written == header_digest(self.0), self.page_id() == id) {
            (false, _) => Err(faults::DAMAGED_HEADER),
            (true, false) => Err(faults::WRONG_PAGE),
            (true, true) => Ok(()),
        }
    }

    pub fn verify_payload(&self, id: PageId) -> Result<(), Fault> {
        let written = u64::from_le_bytes(field(self.0, usize::from(self.0[ENCODING_HEADER_AT])));
        match written == payload_digest(self.payload(), id) {
            true => Ok(()),
            false => Err(faults::DAMAGED_PAYLOAD),
        }
    }
}

fn payload_start(page: &[u8]) -> usize {
    usize::from(page[PAYLOAD_AT]).min(page.len())
}

fn header_digest(page: &[u8]) -> u64 {
    let length = payload_start(page);
    let mut header = [0; LONGEST_HEADER];
    header[..length].copy_from_slice(&page[..length]);
    header[DIGEST_AT..DIGEST_AT + DIGEST_BYTES].fill(0);
    xxh3_64(&header[..length])
}

fn payload_digest(payload: &[u8], id: PageId) -> u64 {
    xxh3_64_with_seed(payload, u64::from(id.0))
}

fn blend(payload: &mut [u8], key: XorKey) {
    let mask = key.mask();
    payload.iter_mut().for_each(|byte| *byte ^= mask);
}

pub fn prepare(page: &mut [u8], kind: Kind, detail: u8) {
    page[HEADER_VERSION_AT] = HEADER_VERSION;
    page[ENCODING_AT] = Encoding::PLAIN.0;
    page[ENCODING_HEADER_AT] = ENCODING_HEADER as u8;
    page[PAYLOAD_AT] = PLAIN_OVERHEAD as u8;
    page[PAGE_KIND_AT] = kind.code();
    page[PAGE_DETAIL_AT] = detail;
    page[PAGE_FORMAT_AT] = 0;
    put(page, LOGICAL_ID_AT, PageId::NONE.0.to_le_bytes());
    put(page, PARENT_ID_AT, PageId::NONE.0.to_le_bytes());
    put(page, WRITE_VERSION_AT, Version::INVALID.0.to_le_bytes());
}

pub fn payload_range(page: &[u8]) -> Range<usize> {
    payload_start(page)..page.len()
}

pub fn trace(page: &mut [u8], logical: PageId, parent: PageId) {
    put(page, LOGICAL_ID_AT, logical.0.to_le_bytes());
    put(page, PARENT_ID_AT, parent.0.to_le_bytes());
}

pub fn stamp(page: &mut [u8], id: PageId, version: Version, time: f64) {
    put(page, PAGE_ID_AT, id.0.to_le_bytes());
    put(page, WRITE_VERSION_AT, version.0.to_le_bytes());
    put(page, WRITE_TIME_AT, time.to_le_bytes());
}

fn seal_payload(bytes: &mut [u8], id: PageId) {
    let digest = payload_digest(&bytes[payload_range(bytes)], id);
    let at = usize::from(bytes[ENCODING_HEADER_AT]);
    put(bytes, at, digest.to_le_bytes());
}

pub fn seal(page: &impl Page, id: PageId) -> Result<(), Fault> {
    let encoding = page.read(|bytes| Envelope::of(bytes).map(|envelope| envelope.encoding()))?;
    match encoding.scheme()? {
        Scheme::Digest => page.write(|bytes| seal_payload(bytes, id)),
        Scheme::Xor => {
            let key = page.xor_key();
            page.write(|bytes| {
                seal_payload(bytes, id);
                let key_at = usize::from(bytes[ENCODING_HEADER_AT]) + DIGEST_BYTES;
                bytes[key_at] = key.key;
                let payload = payload_range(bytes);
                blend(&mut bytes[payload], key);
            });
        }
        Scheme::Cipher => page.encrypt(id)?,
    }
    page.write(|bytes| {
        let digest = header_digest(bytes);
        put(bytes, DIGEST_AT, digest.to_le_bytes());
    });
    Ok(())
}

pub fn open_payload(page: &impl Page, id: PageId) -> Result<(), Fault> {
    let encoding = page.read(|bytes| Envelope::of(bytes).map(|envelope| envelope.encoding()))?;
    let verify = |bytes: &[u8]| Envelope::of(bytes)?.verify_payload(id);
    match encoding.scheme()? {
        Scheme::Digest => page.read(verify),
        Scheme::Xor => {
            let key = page.xor_key();
            page.write(|bytes| {
                let payload = payload_range(bytes);
                blend(&mut bytes[payload], key);
                verify(bytes)
            })
        }
        Scheme::Cipher => page.decrypt(id),
    }
}
