use bytes::Bytes;
use crustacean_core::key::KeyRange;

use crate::{
    identity::Id,
    keyspace::{AUDIT_RANGES, AUDIT_SERVERS, AUDITS},
    region_map::RegionMap,
    scrub::record::Kind,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sphere {
    Everywhere,
    On(Id),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Subject {
    pub kind: Kind,
    pub id: Id,
}

fn kept_under(prefix: &[u8], kind: Kind, ids: &[Id]) -> Vec<u8> {
    let start = [prefix, &[kind as u8, b'/']].concat();
    ids.iter().fold(start, |mut key, id| {
        key.extend(id.first().to_be_bytes());
        key.push(b'/');
        key
    })
}

pub fn records_of(kind: Kind) -> KeyRange {
    KeyRange::starting_with(kept_under(AUDITS, kind, &[]).into())
}

impl Subject {
    pub fn key(self) -> Bytes {
        let mut key = kept_under(AUDITS, self.kind, &[]);
        key.extend(self.id.first().to_be_bytes());
        key.into()
    }

    pub fn progress(self, sphere: Sphere) -> RegionMap {
        RegionMap::under(match sphere {
            Sphere::Everywhere => kept_under(AUDIT_RANGES, self.kind, &[self.id]).into(),
            Sphere::On(server) => kept_under(AUDIT_SERVERS, self.kind, &[self.id, server]).into(),
        })
    }

    pub fn all_progress(self) -> KeyRange {
        let prefix = match self.kind {
            Kind::Servers => AUDIT_SERVERS,
            Kind::Regions | Kind::Replicas | Kind::Locations => AUDIT_RANGES,
        };
        KeyRange::starting_with(kept_under(prefix, self.kind, &[self.id]).into())
    }
}
