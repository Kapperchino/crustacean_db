use bytes::Bytes;
use crustacean_core::{key::KeyRange, tuple};

const ACTIVE_RESTORE_IDS: &[u8] = b"\xff/metacluster/activeRestoreIds";
const CLUSTERS: &[u8] = b"metacluster/dataCluster/metadata/";
const CONNECTIONS: &[u8] = b"metacluster/dataCluster/connectionString/";

fn named(prefix: &'static [u8], name: &[u8]) -> Bytes {
    [prefix, &tuple::bytes(name)].concat().into()
}

pub fn cluster_entry(name: &[u8]) -> Bytes {
    named(CLUSTERS, name)
}

pub fn cluster_connection(name: &[u8]) -> Bytes {
    named(CONNECTIONS, name)
}

pub fn active_restore_ids() -> KeyRange {
    KeyRange::starting_with(Bytes::from_static(ACTIVE_RESTORE_IDS))
}
