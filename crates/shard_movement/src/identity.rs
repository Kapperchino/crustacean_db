use std::fmt;

use crustacean_core::chained::Scatter;
use crustacean_runtime::event::Value;

use crate::reports::NOTHING;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct Id(pub [u64; 2]);

const ARCHIVE: u64 = 869_199;
const EMPTY_MOVE: u64 = 0x222_2222;

impl Scatter for Id {
    fn scatter(&self) -> u64 {
        self.first()
    }
}

impl Id {
    pub const NONE: Self = Self([0, 0]);
    pub const ANONYMOUS_MOVE: Self = Self([0x66_6666, 0x8888_8888]);

    pub fn is_none(self) -> bool {
        self == Self::NONE
    }

    pub fn first(self) -> u64 {
        self.0[0]
    }

    pub fn is_archive(self) -> bool {
        self.0[1] == ARCHIVE
    }

    pub fn move_type(self) -> i64 {
        match self {
            Self::ANONYMOUS_MOVE | Self([_, 0 | EMPTY_MOVE]) => 0,
            Self([_, version]) => (version & 0xff) as i64,
        }
    }

    pub fn encoded(self) -> [u8; 16] {
        let Self([first, second]) = self;
        let (first, second) = (first.to_le_bytes(), second.to_le_bytes());
        std::array::from_fn(|index| match index {
            0..8 => first[index],
            _ => second[index - 8],
        })
    }

    pub fn decoded(encoded: &[u8; 16]) -> Self {
        let half = |begin| u64::from_le_bytes(std::array::from_fn(|index| encoded[begin + index]));
        Self([half(0), half(8)])
    }

    pub fn emptied(shard: u64) -> Self {
        Self([shard, EMPTY_MOVE])
    }

    pub fn summary(self) -> String {
        format!("{:016x}", self.0[0])
    }
}

impl fmt::Display for Id {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:016x}{:016x}", self.0[0], self.0[1])
    }
}

impl From<Id> for [u64; 2] {
    fn from(id: Id) -> Self {
        id.0
    }
}

impl From<Id> for Value {
    fn from(id: Id) -> Self {
        id.summary().into()
    }
}

pub fn describe(ids: &[Id]) -> String {
    match ids {
        [] => NOTHING.to_owned(),
        _ => ids
            .iter()
            .map(|id| id.summary())
            .collect::<Vec<_>>()
            .join(","),
    }
}
