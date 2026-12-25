use std::fmt::{Display, Formatter, Result};

use crustacean_runtime::event::Value;

const HALF: usize = size_of::<u64>();

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogId(pub [u64; 2]);

impl LogId {
    pub const ENCODED_SIZE: usize = 2 * HALF;

    pub fn encoded(self) -> [u8; Self::ENCODED_SIZE] {
        let halves = self.0.map(u64::to_le_bytes);
        std::array::from_fn(|at| halves[at / HALF][at % HALF])
    }
}

impl From<[u8; LogId::ENCODED_SIZE]> for LogId {
    fn from(encoded: [u8; Self::ENCODED_SIZE]) -> Self {
        Self(std::array::from_fn(|half| {
            u64::from_le_bytes(std::array::from_fn(|at| encoded[half * HALF + at]))
        }))
    }
}

impl Display for LogId {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Result {
        let [first, second] = self.0;
        write!(formatter, "{first:016x}{second:016x}")
    }
}

impl From<LogId> for Value {
    fn from(LogId([first, _]): LogId) -> Self {
        Self::from(format!("{first:016x}"))
    }
}
