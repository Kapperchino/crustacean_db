use bytes::{BufMut, Bytes, BytesMut};
use crustacean_core::{key::KeyRange, tuple};
use crustacean_runtime::fault::Fault;
use crustacean_wire::{
    greeting::ProtocolVersion,
    identity::Identified,
    packet::{decode, encode},
    value::Member,
};

pub const REGISTRATION: &[u8] = b"\xff/metacluster/clusterRegistration";
pub const TENANT_MODE: &[u8] = b"\xff/conf/tenant_mode";
const ACTIVE_RESTORE_IDS: &[u8] = b"\xff/metacluster/activeRestoreIds";
const CLUSTERS: &[u8] = b"metacluster/dataCluster/metadata/";
const CONNECTIONS: &[u8] = b"metacluster/dataCluster/connectionString/";
const VERSION: usize = size_of::<u64>();

pub fn stored<M: Identified + Member>(value: &Bytes) -> Result<M, Fault> {
    value
        .len()
        .checked_sub(VERSION)
        .and_then(|_| decode(value.slice(VERSION..)).ok())
        .ok_or_else(|| Fault::violated("a stored entry is readable"))
}

pub fn storable<M: Identified + Member>(entry: &M) -> Bytes {
    let entry = encode(entry).finish();
    let mut value = BytesMut::with_capacity(VERSION + entry.len());
    value.put_u64_le(ProtocolVersion::PLAIN.0);
    value.put(entry);
    value.freeze()
}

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
