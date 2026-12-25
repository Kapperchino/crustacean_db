use std::collections::BTreeMap;

use bytes::Bytes;

pub const DATA_CENTER: &[u8] = b"dcid";
pub const DATA_HALL: &[u8] = b"data_hall";
pub const PROCESS: &[u8] = b"processid";
pub const ZONE: &[u8] = b"zoneid";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Locality(BTreeMap<Bytes, Option<Bytes>>);

impl Locality {
    pub fn get(&self, name: &[u8]) -> Option<&Bytes> {
        self.0.get(name).and_then(Option::as_ref)
    }

    pub fn names(&self, name: &[u8]) -> bool {
        self.0.contains_key(name)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&Bytes, &Option<Bytes>)> {
        self.0.iter()
    }
}

impl FromIterator<(Bytes, Option<Bytes>)> for Locality {
    fn from_iter<I: IntoIterator<Item = (Bytes, Option<Bytes>)>>(attributes: I) -> Self {
        Self(attributes.into_iter().collect())
    }
}
