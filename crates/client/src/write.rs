use bytes::Bytes;
use crustacean_core::{
    atomic::{AtomicOp, VALUE_SIZE_LIMIT},
    error::ErrorCode,
    key::KeyRange,
    mutation::{Mutation, Operation, StampTemplate},
    system::METADATA_VERSION,
};

use crate::options::{Addressing, Options, WriteTracking};

const KEY_SIZE_LIMIT: usize = 10_000;
const SYSTEM_KEY_SIZE_LIMIT: usize = 30_000;
const TENANT_PREFIX_SIZE: usize = 8;
const MUTATION_OVERHEAD: usize = 44;
const RANGE_OVERHEAD: usize = 24;

pub fn longest_readable(key: &[u8]) -> usize {
    match key.first() {
        Some(0xff) => SYSTEM_KEY_SIZE_LIMIT,
        _ => KEY_SIZE_LIMIT + TENANT_PREFIX_SIZE,
    }
}

pub fn longest_writable(key: &[u8], addressing: Addressing) -> usize {
    match (key.first(), addressing) {
        (Some(0xff), _) => SYSTEM_KEY_SIZE_LIMIT,
        (_, Addressing::Plain) => KEY_SIZE_LIMIT,
        (_, Addressing::Raw) => KEY_SIZE_LIMIT + TENANT_PREFIX_SIZE,
    }
}

pub fn shortened(range: &KeyRange) -> Result<KeyRange, ErrorCode> {
    let clip = |key: &Bytes| key.slice(..key.len().min(longest_readable(key) + 1));
    KeyRange::new(clip(range.begin()), clip(range.end()))
}

pub fn range_size(range: &KeyRange) -> usize {
    RANGE_OVERHEAD + range.begin().len() + range.end().len()
}

pub fn operation_size(operation: &Operation) -> usize {
    MUTATION_OVERHEAD
        + match operation {
            Operation::Plain(Mutation::Set { key, value }) => key.len() + value.len(),
            Operation::Plain(Mutation::ClearRange(range)) => {
                range.begin().len() + range.end().len()
            }
            Operation::Plain(Mutation::Atomic { key, operand, .. }) => key.len() + operand.len(),
            Operation::StampedKey { key, value } => key.encoded().len() + value.len(),
            Operation::StampedValue { key, value } => key.len() + value.encoded().len(),
        }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Write {
    Set {
        key: Bytes,
        value: Bytes,
    },
    Clear(Bytes),
    ClearRange(KeyRange),
    Atomic {
        op: AtomicOp,
        key: Bytes,
        operand: Bytes,
    },
    StampedKey {
        key: StampTemplate,
        value: Bytes,
    },
    StampedValue {
        key: Bytes,
        value: StampTemplate,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admission {
    Apply(Write),
    Ignore,
}

impl Write {
    pub fn admit(self, options: &Options) -> Result<Admission, ErrorCode> {
        match self {
            Self::Clear(key) => {
                options.may_write(&key)?;
                Ok(match key.len() <= longest_readable(&key) {
                    true => Admission::Apply(Self::Clear(key)),
                    false => Admission::Ignore,
                })
            }
            Self::ClearRange(range) => {
                options.may_write_up_to(range.end())?;
                shortened(&range).map(|range| Admission::Apply(Self::ClearRange(range)))
            }
            Self::StampedValue { ref key, ref value } if key == METADATA_VERSION => value
                .encoded()
                .iter()
                .all(|byte| *byte == 0)
                .then(|| Admission::Apply(self.clone()))
                .ok_or(ErrorCode::CLIENT_INVALID_OPERATION),
            Self::Set { ref key, .. } | Self::Atomic { ref key, .. } if key == METADATA_VERSION => {
                Err(ErrorCode::CLIENT_INVALID_OPERATION)
            }
            Self::Set { ref key, ref value } => {
                admit_point(options, key, key.len(), value.len())?;
                Ok(Admission::Apply(self))
            }
            Self::Atomic {
                ref key,
                ref operand,
                ..
            } => {
                admit_point(options, key, key.len(), operand.len())?;
                Ok(Admission::Apply(self))
            }
            Self::StampedKey { ref key, ref value } => {
                admit_point(options, key.template(), key.encoded().len(), value.len())?;
                Ok(Admission::Apply(self))
            }
            Self::StampedValue { ref key, ref value } => {
                admit_point(options, key, key.len(), value.encoded().len())?;
                Ok(Admission::Apply(self))
            }
        }
    }

    pub fn conflict(&self) -> Option<KeyRange> {
        match self {
            Self::Set { key, .. }
            | Self::Clear(key)
            | Self::Atomic { key, .. }
            | Self::StampedValue { key, .. } => Some(KeyRange::single(key.clone())),
            Self::ClearRange(range) => Some(range.clone()),
            Self::StampedKey { .. } => None,
        }
    }

    pub fn size(&self, tracking: WriteTracking) -> usize {
        let conflict = self.conflict().as_ref().map_or(0, range_size);
        let mutation = match self {
            Self::Set { key, value } => MUTATION_OVERHEAD + key.len() + value.len(),
            Self::Clear(_) => conflict,
            Self::ClearRange(range) => MUTATION_OVERHEAD + range.begin().len() + range.end().len(),
            Self::Atomic { key, operand, .. } => MUTATION_OVERHEAD + key.len() + operand.len(),
            Self::StampedKey { key, value } => {
                MUTATION_OVERHEAD + key.encoded().len() + value.len()
            }
            Self::StampedValue { key, value } => {
                MUTATION_OVERHEAD + key.len() + value.encoded().len()
            }
        };
        match tracking {
            WriteTracking::Conflicting => mutation + conflict,
            WriteTracking::NextWriteExempt => mutation,
        }
    }
}

fn admit_point(
    options: &Options,
    key: &[u8],
    key_bytes: usize,
    value_bytes: usize,
) -> Result<(), ErrorCode> {
    options.may_write(key)?;
    (key_bytes <= longest_writable(key, options.addressing))
        .then_some(())
        .ok_or(ErrorCode::KEY_TOO_LARGE)?;
    (value_bytes <= VALUE_SIZE_LIMIT)
        .then_some(())
        .ok_or(ErrorCode::VALUE_TOO_LARGE)
}
