use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;
use crustacean_storage::{excerpt::Extent, location::Location};

const COUNT_BYTES: usize = size_of::<u32>();
const WORDS: usize = 4;
const WORD: usize = size_of::<u64>();

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Spilled {
    pub version: Version,
    pub start: Location,
    pub length: u32,
    pub message_bytes: u32,
}

impl Spilled {
    pub const ENCODED_SIZE: usize = WORDS * WORD;

    pub fn extent(&self) -> Extent {
        Extent {
            start: self.start,
            end: self.start.plus(i64::from(self.length)),
        }
    }

    fn encoded(&self) -> [u8; Self::ENCODED_SIZE] {
        let lengths = u64::from(self.length) | u64::from(self.message_bytes) << u32::BITS;
        let words = [self.version.0 as u64, 0, self.start.0 as u64, lengths].map(u64::to_le_bytes);
        std::array::from_fn(|at| words[at / WORD][at % WORD])
    }

    pub fn list(encoded: &[u8]) -> Result<Vec<Self>, Fault> {
        let (count, records) = encoded
            .split_first_chunk::<COUNT_BYTES>()
            .ok_or_else(|| Fault::violated("a spilled reference list has a count"))?;
        let records = records.as_chunks::<{ Self::ENCODED_SIZE }>().0;
        records
            .get(..u32::from_le_bytes(*count) as usize)
            .map(|records| records.iter().map(Self::from).collect())
            .ok_or_else(|| {
                Fault::violated("a spilled reference list holds as many records as it counts")
            })
    }
}

impl From<&[u8; Spilled::ENCODED_SIZE]> for Spilled {
    fn from(encoded: &[u8; Self::ENCODED_SIZE]) -> Self {
        let [version, _, start, lengths]: [u64; WORDS] = std::array::from_fn(|word| {
            u64::from_le_bytes(std::array::from_fn(|at| encoded[word * WORD + at]))
        });
        Self {
            version: Version(version as i64),
            start: Location(start as i64),
            length: lengths as u32,
            message_bytes: (lengths >> u32::BITS) as u32,
        }
    }
}

#[derive(Default)]
pub struct Batch {
    count: u32,
    records: Vec<u8>,
}

impl Batch {
    pub fn push(&mut self, spilled: &Spilled) {
        self.count += 1;
        self.records.extend_from_slice(&spilled.encoded());
    }

    pub fn size_after_next(&self) -> usize {
        COUNT_BYTES + self.records.len() + Spilled::ENCODED_SIZE
    }

    pub fn take(&mut self) -> Option<Bytes> {
        let batch = std::mem::take(self);
        (batch.count > 0).then(|| {
            [batch.count.to_le_bytes().as_slice(), &batch.records]
                .concat()
                .into()
        })
    }
}
