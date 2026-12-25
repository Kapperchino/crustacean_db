use std::net::{IpAddr, SocketAddr};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, mutation::Mutation, store::Snapshot, system::CLUSTER_ID};
use crustacean_wire::{greeting::ProtocolVersion, packet::encode, uid::Uid};

use crate::native::cluster::Cluster;

const RECORD_VERSION: u64 = 0x0FDB_00B0_6201_0001;
const INITIALIZED: &[u8] = b"\xff/conf/initialized";
const KEY_SERVERS: &[u8] = b"\xff/keyServers/";
const LAST_KEY: &[u8] = b"\xff\xff";
const SERVER_LIST: &[u8] = b"\xff/serverList/";
const SERVER_TAGS: &[u8] = b"\xff/serverTag/";
const WORKERS: &[u8] = b"\xff/worker/";
const LOGS: &[u8] = b"\xff/logs";
const NO_ITEMS: [u8; 4] = 0u32.to_le_bytes();
const ONE_ITEM: [u8; 4] = 1u32.to_le_bytes();
const ONE_REPLICA: &[u8] = b"\x01\x00\x01b\xb0\x00\xdb\x0f\x03\x00\x00\x00One";
const FIRST_TAG: [u8; 3] = [0; 3];
const UNSET_CLASS: [u8; 4] = [0; 4];
const PUBLIC: [u8; 2] = [0; 2];

struct Setting {
    key: &'static [u8],
    value: &'static [u8],
}

const DEFAULTS: [Setting; 9] = [
    Setting {
        key: INITIALIZED,
        value: b"1",
    },
    Setting {
        key: b"\xff/conf/log_anti_quorum",
        value: b"0",
    },
    Setting {
        key: b"\xff/conf/log_engine",
        value: b"2",
    },
    Setting {
        key: b"\xff/conf/log_replicas",
        value: b"1",
    },
    Setting {
        key: b"\xff/conf/log_replication_policy",
        value: ONE_REPLICA,
    },
    Setting {
        key: b"\xff/conf/storage_engine",
        value: b"1",
    },
    Setting {
        key: b"\xff/conf/storage_replicas",
        value: b"1",
    },
    Setting {
        key: b"\xff/conf/storage_replication_policy",
        value: ONE_REPLICA,
    },
    Setting {
        key: b"\xff/conf/tenant_mode",
        value: b"1",
    },
];

fn set(key: Vec<u8>, value: Vec<u8>) -> Mutation {
    Mutation::Set {
        key: key.into(),
        value: value.into(),
    }
}

fn sized(content: &[u8]) -> Vec<u8> {
    [&(content.len() as u32).to_le_bytes(), content].concat()
}

fn record(content: &[&[u8]]) -> Vec<u8> {
    [RECORD_VERSION.to_le_bytes().to_vec(), content.concat()].concat()
}

fn location(address: SocketAddr) -> Vec<u8> {
    let ip = match address.ip() {
        IpAddr::V4(ip) => [vec![0], u32::from(ip).to_le_bytes().to_vec()].concat(),
        IpAddr::V6(ip) => [vec![1], ip.octets().to_vec()].concat(),
    };
    [ip, address.port().to_le_bytes().to_vec(), PUBLIC.to_vec()].concat()
}

fn worker(cluster: &Cluster, address: SocketAddr) -> Mutation {
    let id = cluster.id().to_string();
    let locality: Vec<u8> = ["machineid", "processid", "zoneid"]
        .iter()
        .flat_map(|name| [sized(name.as_bytes()), vec![1], sized(id.as_bytes())].concat())
        .collect();
    set(
        [WORKERS, &sized(id.as_bytes())].concat(),
        record(&[
            &3u64.to_le_bytes(),
            &locality,
            &UNSET_CLASS,
            &location(address),
        ]),
    )
}

fn topology(cluster: &Cluster, address: SocketAddr) -> impl Iterator<Item = Mutation> {
    let id = cluster.id().to_bytes();
    let interface = encode(&cluster.storage_server(address));
    let stale = [SERVER_LIST, SERVER_TAGS, WORKERS]
        .map(|prefix| Mutation::ClearRange(KeyRange::starting_with(Bytes::from_static(prefix))));
    stale.into_iter().chain([
        set(KEY_SERVERS.to_vec(), record(&[&ONE_ITEM, &id, &NO_ITEMS])),
        set([KEY_SERVERS, LAST_KEY].concat(), Vec::new()),
        set(
            [SERVER_LIST, &id].concat(),
            [
                &ProtocolVersion::CURRENT.0.to_le_bytes(),
                interface.written(),
            ]
            .concat(),
        ),
        set([SERVER_TAGS, &id].concat(), record(&[&FIRST_TAG])),
        set(
            LOGS.to_vec(),
            record(&[&ONE_ITEM, &id, &location(address), &NO_ITEMS]),
        ),
        worker(cluster, address),
    ])
}

pub fn describing(cluster: &Cluster, address: SocketAddr, snapshot: &Snapshot) -> Vec<Mutation> {
    let identity = match snapshot.get(CLUSTER_ID) {
        Some(_) => None,
        None => Some(set(
            CLUSTER_ID.to_vec(),
            [
                ProtocolVersion::PLAIN.0.to_le_bytes().as_slice(),
                &Uid::random().to_bytes(),
            ]
            .concat(),
        )),
    };
    let defaults = match snapshot.get(INITIALIZED) {
        Some(_) => [].iter(),
        None => DEFAULTS.iter(),
    };
    defaults
        .map(|Setting { key, value }| set(key.to_vec(), value.to_vec()))
        .chain(identity)
        .chain(topology(cluster, address))
        .collect()
}
