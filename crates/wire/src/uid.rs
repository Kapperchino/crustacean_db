use std::{fmt, ops::Range};

use crate::{identity::Identified, inline, layout::Shape};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Uid {
    pub first: u64,
    pub second: u64,
}

impl Uid {
    pub const SIZE: usize = 16;
    const WELL_KNOWN: u64 = u64::MAX;
    const STREAM: u64 = 1;

    pub const fn well_known(id: u64) -> Self {
        Self {
            first: Self::WELL_KNOWN,
            second: id,
        }
    }

    pub fn named(text: &str) -> Option<Self> {
        let half = |part: Range<usize>| u64::from_str_radix(text.get(part)?, 16).ok();
        Some(Self {
            first: half(0..16)?,
            second: half(16..32)?,
        })
    }

    pub fn abbreviated(self) -> String {
        format!("{:016x}", self.first)
    }

    pub fn random() -> Self {
        Self {
            first: fastrand::u64(..),
            second: fastrand::u64(..),
        }
    }

    pub fn random_stream() -> Self {
        let Self { first, second } = Self::random();
        Self {
            first: first | Self::STREAM,
            second,
        }
    }

    pub fn random_reply() -> Self {
        let Self { first, second } = Self::random();
        Self {
            first: first & !Self::STREAM,
            second,
        }
    }

    pub fn adjusted(self, index: u32) -> Self {
        let [low, high] = [self.second as u32, (self.second >> 32) as u32];
        Self {
            first: self.first.wrapping_add(u64::from(index) << 32),
            second: u64::from(high) << 32 | u64::from(low.wrapping_add(index)),
        }
    }

    pub fn kind(self) -> TokenKind {
        match (self.first, self.first & Self::STREAM) {
            (Self::WELL_KNOWN, _) => TokenKind::WellKnown,
            (_, Self::STREAM) => TokenKind::Stream,
            _ => TokenKind::Reply,
        }
    }

    pub fn to_bytes(self) -> [u8; Self::SIZE] {
        let [first, second] = [self.first, self.second].map(u64::to_le_bytes);
        std::array::from_fn(|index| match index {
            0..8 => first[index],
            _ => second[index - 8],
        })
    }

    pub fn from_bytes(bytes: [u8; Self::SIZE]) -> Self {
        let half =
            |skip: usize| u64::from_le_bytes(std::array::from_fn(|index| bytes[skip + index]));
        Self {
            first: half(0),
            second: half(8),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenKind {
    WellKnown,
    Stream,
    Reply,
}

impl fmt::Display for Uid {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:016x}{:016x}", self.first, self.second)
    }
}

impl Identified for Uid {
    const IDENTIFIER: u32 = 15597147;
}

inline!(
    Uid,
    Shape {
        size: Uid::SIZE,
        align: 8,
    },
    Uid::to_bytes,
    |bytes| Ok(Uid::from_bytes(bytes))
);
