use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::{
    atomic::{AtomicOp, VALUE_SIZE_LIMIT},
    error::ErrorCode,
    key::{KeyRange, prefixed, successor},
    store::Snapshot,
    version::{Version, Versionstamp},
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Mutation {
    Set {
        key: Bytes,
        value: Bytes,
    },
    ClearRange(KeyRange),
    Atomic {
        op: AtomicOp,
        key: Bytes,
        operand: Bytes,
    },
}

impl Mutation {
    pub fn prefixed(&self, prefix: &Bytes) -> Self {
        match self {
            Self::Set { key, value } => Self::Set {
                key: prefixed(prefix, key),
                value: value.clone(),
            },
            Self::ClearRange(range) => Self::ClearRange(range.prefixed(prefix)),
            Self::Atomic { op, key, operand } => Self::Atomic {
                op: *op,
                key: prefixed(prefix, key),
                operand: operand.clone(),
            },
        }
    }

    pub fn apply(&self, snapshot: Snapshot) -> Snapshot {
        match self {
            Self::Set { key, value } => snapshot.insert(key.clone(), value.clone()),
            Self::ClearRange(range) => snapshot.without(range),
            Self::Atomic { op, key, operand } => {
                match op.apply(snapshot.get(key), operand, VALUE_SIZE_LIMIT) {
                    Some(value) => snapshot.insert(key.clone(), value),
                    None => snapshot.without(&KeyRange::single(key.clone())),
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OffsetWidth {
    TwoBytes,
    FourBytes,
}

#[derive(Deserialize)]
struct Placeholder {
    bytes: Bytes,
    offset: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Placeholder")]
pub struct StampTemplate {
    bytes: Bytes,
    offset: usize,
}

impl TryFrom<Placeholder> for StampTemplate {
    type Error = ErrorCode;

    fn try_from(Placeholder { bytes, offset }: Placeholder) -> Result<Self, ErrorCode> {
        offset
            .checked_add(Versionstamp::LEN)
            .filter(|end| *end <= bytes.len())
            .map(|_| Self { bytes, offset })
            .ok_or(ErrorCode::CLIENT_INVALID_OPERATION)
    }
}

impl StampTemplate {
    pub fn parse(encoded: &Bytes, width: OffsetWidth) -> Result<Self, ErrorCode> {
        match width {
            OffsetWidth::TwoBytes => encoded
                .split_last_chunk::<2>()
                .map(|(body, suffix)| (body, usize::from(u16::from_le_bytes(*suffix)))),
            OffsetWidth::FourBytes => encoded.split_last_chunk::<4>().and_then(|(body, suffix)| {
                usize::try_from(i32::from_le_bytes(*suffix))
                    .ok()
                    .map(|offset| (body, offset))
            }),
        }
        .ok_or(ErrorCode::CLIENT_INVALID_OPERATION)
        .and_then(|(body, offset)| {
            Self::try_from(Placeholder {
                bytes: encoded.slice_ref(body),
                offset,
            })
        })
    }

    pub fn template(&self) -> &Bytes {
        &self.bytes
    }

    pub fn encoded(&self) -> Bytes {
        self.with_position(&self.bytes)
    }

    pub fn placeholder(&self, floor: Version) -> Bytes {
        self.with_position(&self.fill(Versionstamp {
            version: floor,
            batch: 0,
        }))
    }

    fn with_position(&self, bytes: &[u8]) -> Bytes {
        [bytes, &(self.offset as i32).to_le_bytes()].concat().into()
    }

    pub fn prefixed(&self, prefix: &Bytes) -> Self {
        Self {
            bytes: prefixed(prefix, &self.bytes),
            offset: self.offset + prefix.len(),
        }
    }

    pub fn possible_keys(&self, floor: Version) -> Result<KeyRange, ErrorCode> {
        let lowest = Versionstamp {
            version: floor,
            batch: 0,
        };
        let highest = Versionstamp {
            version: Version(-1),
            batch: u16::MAX,
        };
        KeyRange::new(self.fill(lowest), successor(&self.fill(highest)))
    }

    pub fn fill(&self, stamp: Versionstamp) -> Bytes {
        [
            &self.bytes[..self.offset],
            &stamp.to_bytes(),
            &self.bytes[self.offset + Versionstamp::LEN..],
        ]
        .concat()
        .into()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Operation {
    Plain(Mutation),
    StampedKey { key: StampTemplate, value: Bytes },
    StampedValue { key: Bytes, value: StampTemplate },
}

impl Operation {
    pub fn prefixed(&self, prefix: &Bytes) -> Self {
        match self {
            Self::Plain(mutation) => Self::Plain(mutation.prefixed(prefix)),
            Self::StampedKey { key, value } => Self::StampedKey {
                key: key.prefixed(prefix),
                value: value.clone(),
            },
            Self::StampedValue { key, value } => Self::StampedValue {
                key: prefixed(prefix, key),
                value: value.clone(),
            },
        }
    }

    pub fn stamped_key(&self, stamp: Versionstamp) -> Option<KeyRange> {
        match self {
            Self::StampedKey { key, .. } => Some(KeyRange::single(key.fill(stamp))),
            Self::Plain(_) | Self::StampedValue { .. } => None,
        }
    }

    pub fn finalize(&self, stamp: Versionstamp) -> Mutation {
        match self {
            Self::Plain(mutation) => mutation.clone(),
            Self::StampedKey { key, value } => Mutation::Set {
                key: key.fill(stamp),
                value: value.clone(),
            },
            Self::StampedValue { key, value } => Mutation::Set {
                key: key.clone(),
                value: value.fill(stamp),
            },
        }
    }
}
