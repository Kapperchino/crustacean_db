use bytes::Bytes;
use crustacean_runtime::fault::Fault;

use crate::codec::Coded;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Identity {
    pub first: u64,
    pub second: u64,
}

impl Identity {
    pub const NONE: Self = Self {
        first: 0,
        second: 0,
    };

    pub fn is_known(self) -> bool {
        self != Self::NONE
    }

    pub fn label(self) -> String {
        format!("{:016x}", self.first)
    }
}

impl Coded for Identity {
    fn write(&self, output: &mut Vec<u8>) {
        self.first.write(output);
        self.second.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            first: u64::read(input)?,
            second: u64::read(input)?,
        })
    }
}
