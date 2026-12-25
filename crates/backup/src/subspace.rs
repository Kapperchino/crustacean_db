use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::fault::Fault;

use crate::packed::{Element, Packed};

const FOREIGN_KEY: Fault = Fault::genuine(ErrorCode(2252));

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Subspace(Bytes);

impl Subspace {
    pub fn starting_with(prefix: Bytes) -> Self {
        Self(prefix)
    }

    pub fn within(&self, element: impl Into<Element>) -> Self {
        Self(self.pack(element))
    }

    pub fn key(&self) -> &Bytes {
        &self.0
    }

    pub fn pack(&self, element: impl Into<Element>) -> Bytes {
        let packed = Bytes::from(&Packed(vec![element.into()]));
        [self.0.as_ref(), &packed].concat().into()
    }

    pub fn range(&self) -> KeyRange {
        let [begin, end] = [0x00, 0xff].map(|edge| [self.0.as_ref(), &[edge]].concat().into());
        KeyRange::new(begin, end).expect("a subspace begins before it ends")
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        key.starts_with(&self.0)
    }

    pub fn unpack(&self, key: &Bytes) -> Result<Packed, Fault> {
        match self.contains(key) {
            true => Packed::try_from(&key.slice(self.0.len()..)),
            false => Err(FOREIGN_KEY),
        }
    }
}
