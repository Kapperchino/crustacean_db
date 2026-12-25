use std::fmt;

use crate::table::Key;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(C)]
pub struct Uid(pub [u64; 2]);

impl Uid {
    pub const NONE: Self = Self([0, 0]);

    pub fn brief(self) -> String {
        format!("{:016x}", self.0[0])
    }
}

impl fmt::Display for Uid {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:016x}{:016x}", self.0[0], self.0[1])
    }
}

impl Key for Uid {
    fn digest(&self) -> u64 {
        self.0[0]
    }
}
