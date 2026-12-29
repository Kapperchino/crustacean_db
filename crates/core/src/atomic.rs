use bytes::Bytes;
use serde::{Deserialize, Serialize};

pub const VALUE_SIZE_LIMIT: usize = 100_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AtomicOp {
    Add,
    And,
    LegacyAnd,
    Or,
    Xor,
    AppendIfFits,
    Max,
    Min,
    LegacyMin,
    ByteMin,
    ByteMax,
    CompareAndClear,
}

impl AtomicOp {
    pub fn coded(code: u8) -> Option<Self> {
        match code {
            2 => Some(Self::Add),
            6 => Some(Self::LegacyAnd),
            7 => Some(Self::Or),
            8 => Some(Self::Xor),
            9 => Some(Self::AppendIfFits),
            12 => Some(Self::Max),
            13 => Some(Self::LegacyMin),
            16 => Some(Self::ByteMin),
            17 => Some(Self::ByteMax),
            18 => Some(Self::Min),
            19 => Some(Self::And),
            20 => Some(Self::CompareAndClear),
            _ => None,
        }
    }

    pub fn combine(self, earlier: &Bytes, later: &Bytes) -> Option<Bytes> {
        match self {
            Self::AppendIfFits | Self::CompareAndClear => None,
            Self::ByteMin | Self::ByteMax => self.apply(Some(earlier), later, VALUE_SIZE_LIMIT),
            Self::Add
            | Self::And
            | Self::LegacyAnd
            | Self::Or
            | Self::Xor
            | Self::Max
            | Self::Min
            | Self::LegacyMin => (earlier.len() == later.len())
                .then(|| self.apply(Some(earlier), later, VALUE_SIZE_LIMIT))
                .flatten(),
        }
    }

    pub fn apply(
        self,
        existing: Option<&Bytes>,
        operand: &Bytes,
        longest_value: usize,
    ) -> Option<Bytes> {
        let resized = resize(existing, operand.len());
        match self {
            Self::Add => Some(add(&resized, operand)),
            Self::And => Some(existing.map_or_else(
                || operand.clone(),
                |_| zip_with(&resized, operand, |left, right| left & right),
            )),
            Self::LegacyAnd => Some(zip_with(&resized, operand, |left, right| left & right)),
            Self::Or => Some(zip_with(&resized, operand, |left, right| left | right)),
            Self::Xor => Some(zip_with(&resized, operand, |left, right| left ^ right)),
            Self::AppendIfFits => Some(append_if_fits(existing, operand, longest_value)),
            Self::Max => Some(little_endian_max(resized, operand.clone())),
            Self::Min => Some(existing.map_or_else(
                || operand.clone(),
                |_| little_endian_min(resized, operand.clone()),
            )),
            Self::LegacyMin => Some(little_endian_min(resized, operand.clone())),
            Self::ByteMin => existing.min(Some(operand)).or(Some(operand)).cloned(),
            Self::ByteMax => existing.max(Some(operand)).cloned(),
            Self::CompareAndClear => existing.filter(|value| *value != operand).cloned(),
        }
    }
}

fn resize(existing: Option<&Bytes>, len: usize) -> Bytes {
    existing
        .into_iter()
        .flatten()
        .copied()
        .chain(std::iter::repeat(0))
        .take(len)
        .collect()
}

fn zip_with(left: &Bytes, right: &Bytes, combine: impl Fn(u8, u8) -> u8) -> Bytes {
    left.iter()
        .zip(right)
        .map(|(left, right)| combine(*left, *right))
        .collect()
}

fn add(left: &Bytes, right: &Bytes) -> Bytes {
    left.iter()
        .zip(right)
        .scan(0u16, |carry, (left, right)| {
            let sum = u16::from(*left) + u16::from(*right) + *carry;
            *carry = sum >> 8;
            Some(sum.to_le_bytes()[0])
        })
        .collect()
}

fn append_if_fits(existing: Option<&Bytes>, operand: &Bytes, longest: usize) -> Bytes {
    let current = existing.cloned().unwrap_or_default();
    match current.len() {
        0 => operand.clone(),
        len if len + operand.len() <= longest => current.iter().chain(operand).copied().collect(),
        _ => current,
    }
}

fn little_endian_max(left: Bytes, right: Bytes) -> Bytes {
    std::cmp::max_by(left, right, |left, right| {
        left.iter().rev().cmp(right.iter().rev())
    })
}

fn little_endian_min(left: Bytes, right: Bytes) -> Bytes {
    std::cmp::min_by(left, right, |left, right| {
        left.iter().rev().cmp(right.iter().rev())
    })
}
