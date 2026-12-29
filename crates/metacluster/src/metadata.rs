use bytes::Bytes;
use crustacean_core::{key::KeyRange, tuple};
use crustacean_runtime::fault::Fault;
use crustacean_tenancy::{
    deed::Deed,
    stored::{elements, text},
};
use crustacean_wire::uid::Uid;

const ACTIVE_RESTORE_IDS: &[u8] = b"\xff/metacluster/activeRestoreIds";
const REGISTRATION_TOMBSTONES: &[u8] = b"\xff/metacluster/registrationTombstones";

pub struct Column(&'static [u8]);

pub const ENTRIES: Column = Column(b"metacluster/dataCluster/metadata/");
pub const CONNECTIONS: Column = Column(b"metacluster/dataCluster/connectionString/");

impl Column {
    fn key(&self, name: &[u8]) -> Bytes {
        named(self.0, name)
    }

    pub fn between(
        &self,
        transaction: &impl Deed,
        begin: &[u8],
        end: &[u8],
    ) -> Result<KeyRange, Fault> {
        transaction.span(self.key(begin), self.key(end))
    }

    pub fn name_in(&self, key: &Bytes) -> Result<Bytes, Fault> {
        elements(key.slice(self.0.len()..))?
            .first()
            .ok_or_else(|| Fault::violated("a data cluster has a name"))
            .and_then(text)
    }
}

fn named(prefix: &'static [u8], name: &[u8]) -> Bytes {
    [prefix, &tuple::bytes(name)].concat().into()
}

pub fn cluster_entry(name: &[u8]) -> Bytes {
    ENTRIES.key(name)
}

pub fn cluster_connection(name: &[u8]) -> Bytes {
    CONNECTIONS.key(name)
}

pub fn active_restore_id(name: &[u8]) -> Bytes {
    named(ACTIVE_RESTORE_IDS, name)
}

pub fn registration_tombstone(id: Uid) -> Bytes {
    named(REGISTRATION_TOMBSTONES, &id.to_bytes())
}

pub fn active_restore_ids() -> KeyRange {
    KeyRange::starting_with(Bytes::from_static(ACTIVE_RESTORE_IDS))
}
