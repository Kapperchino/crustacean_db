use bytes::Bytes;
use crustacean_core::{
    key::{KeyRange, prefixed},
    tuple,
};

use crate::rules::Identity;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Topic {
    Rules,
    Enumerations,
    Fields,
}

impl Topic {
    fn name(self) -> &'static [u8] {
        match self {
            Self::Rules => b"RulesChanged",
            Self::Enumerations => b"EnumsChanged",
            Self::Fields => b"FieldsChanged",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Layout {
    space: Bytes,
}

impl Layout {
    pub fn new(space: Bytes) -> Self {
        Self { space }
    }

    pub fn space(&self) -> &Bytes {
        &self.space
    }

    fn at<const N: usize>(&self, path: [&[u8]; N]) -> Bytes {
        prefixed(&self.space, &path.map(tuple::bytes).concat().into())
    }

    pub fn rules(&self) -> KeyRange {
        let rules = self.at([b"Rules"]);
        let first = prefixed(&rules, &tuple::of_integer(0));
        KeyRange::starting_with(rules).since(&first)
    }

    pub fn rule_number(&self, key: &Bytes) -> Bytes {
        key.slice(self.at([b"Rules"]).len()..)
    }

    pub fn address(&self, address: &[u8]) -> Bytes {
        self.at([b"Enum", b"Address", address])
    }

    pub fn kind(&self, meter: &Identity) -> Bytes {
        self.at([b"Enum", b"NameType", &meter.name, &meter.kind])
    }

    pub fn changed(&self, topic: Topic) -> Bytes {
        self.at([topic.name()])
    }
}

pub fn compressed(number: i64) -> Bytes {
    let sign = number >> 63;
    let magnitude = number ^ sign;
    let bits = i64::BITS - magnitude.leading_zeros();
    let length = bits / 7 + 1;
    let marks = !(u128::MAX >> length) >> (u128::BITS - 8 * length);
    let encoded = (marks | magnitude as u128) ^ (i128::from(sign) as u128);
    Bytes::copy_from_slice(&encoded.to_be_bytes()[16 - length as usize..])
}
