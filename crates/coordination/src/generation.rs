use bytes::Bytes;
use crustacean_runtime::fault::Fault;

use crate::{codec::Coded, identity::Identity};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Generation {
    pub number: u64,
    pub owner: Identity,
}

impl Generation {
    pub const ZERO: Self = Self {
        number: 0,
        owner: Identity::NONE,
    };
}

impl Coded for Generation {
    fn write(&self, output: &mut Vec<u8>) {
        self.number.write(output);
        self.owner.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            number: u64::read(input)?,
            owner: Identity::read(input)?,
        })
    }
}
