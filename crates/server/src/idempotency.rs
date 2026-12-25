use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use crustacean_core::{
    mutation::Mutation,
    system::IDEMPOTENCY_IDS,
    version::{Version, Versionstamp},
};
use crustacean_wire::greeting::ProtocolVersion;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdempotencyId {
    len: u8,
    bytes: Bytes,
}

impl IdempotencyId {
    const SHORTEST: u8 = 16;

    pub fn new(bytes: &[u8]) -> Option<Self> {
        u8::try_from(bytes.len())
            .ok()
            .filter(|len| *len >= Self::SHORTEST)
            .map(|len| Self {
                len,
                bytes: Bytes::copy_from_slice(bytes),
            })
    }
}

pub fn record_key(version: Version, batch_high_byte: u8) -> Bytes {
    [
        IDEMPOTENCY_IDS,
        &version.0.to_be_bytes(),
        &[batch_high_byte],
    ]
    .concat()
    .into()
}

pub fn recorded_ids(record: &[u8]) -> usize {
    record
        .split_first()
        .and_then(|(len, rest)| rest.get(usize::from(*len) + 1..))
        .map_or(0, |rest| 1 + recorded_ids(rest))
}

pub const RECORD_HEADER: usize = 16;

#[derive(Default)]
pub struct IdempotencyLog(BTreeMap<u8, Vec<u8>>);

impl IdempotencyLog {
    fn header() -> Vec<u8> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_secs());
        [ProtocolVersion::PLAIN.0, now]
            .map(u64::to_le_bytes)
            .concat()
    }

    pub fn record(&mut self, stamp: Versionstamp, id: &IdempotencyId) {
        let [high, low] = stamp.batch.to_be_bytes();
        let record = self.0.entry(high).or_insert_with(Self::header);
        record.push(id.len);
        record.extend_from_slice(&id.bytes);
        record.push(low);
    }

    pub fn into_mutations(self, version: Version) -> impl Iterator<Item = Mutation> {
        self.0.into_iter().map(move |(high, record)| Mutation::Set {
            key: record_key(version, high),
            value: record.into(),
        })
    }
}
