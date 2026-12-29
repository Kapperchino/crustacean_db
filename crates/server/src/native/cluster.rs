use std::{
    hash::{DefaultHasher, Hash, Hasher},
    net::SocketAddr,
};

use bytes::Bytes;
use crustacean_core::{
    store::Snapshot,
    system::{CLUSTER_ID, GLOBAL_CONFIG_VERSION, TENANT_MODE},
    version::Version,
};
use crustacean_wire::{
    address::RequestStream,
    domain::Flag,
    greeting::ProtocolVersion,
    interface::{
        cluster::{
            ClientWorkerInterface, ClientWorkers, ClusterControllerClientInterface,
            ClusterInterface,
        },
        common::{LocalityData, LocalityEntry},
        coordination::{ClientDbInfo, LeaderInfo, TenantMode, VersionHistory},
        proxy::{CommitProxyInterface, GrvProxyInterface},
        storage::StorageServerInterface,
    },
    packet::encode,
    uid::Uid,
};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Settings {
    tenant_mode: u32,
    global_config: Option<Bytes>,
    cluster_id: Uid,
}

impl Settings {
    const OPTIONAL_TENANTS: u32 = 1;

    pub fn keys() -> [Bytes; 3] {
        [TENANT_MODE, GLOBAL_CONFIG_VERSION, CLUSTER_ID].map(Bytes::from_static)
    }

    pub fn read(snapshot: &Snapshot) -> Self {
        Self {
            tenant_mode: snapshot
                .get(TENANT_MODE)
                .and_then(|mode| std::str::from_utf8(mode).ok()?.parse().ok())
                .unwrap_or(Self::OPTIONAL_TENANTS),
            global_config: snapshot.get(GLOBAL_CONFIG_VERSION).cloned(),
            cluster_id: snapshot
                .get(CLUSTER_ID)
                .and_then(|record| record.last_chunk())
                .map(|id| Uid::from_bytes(*id))
                .unwrap_or_default(),
        }
    }

    pub fn global_config_version(&self) -> Version {
        Version(
            self.global_config
                .as_ref()
                .and_then(|version| version.first_chunk())
                .map_or(0, |version| i64::from_be_bytes(*version)),
        )
    }

    fn fingerprint(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.hash(&mut hasher);
        hasher.finish()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Cluster {
    id: Uid,
    pub grv_proxy: Uid,
    pub commit_proxy: Uid,
    pub storage: Uid,
    pub controller: Uid,
    pub worker: Uid,
}

impl Cluster {
    pub fn new() -> Self {
        Self {
            id: Uid::random(),
            grv_proxy: Uid::random().as_stream(),
            commit_proxy: Uid::random().as_stream(),
            storage: Uid::random().as_stream(),
            controller: Uid::random().as_stream(),
            worker: Uid::random().as_stream(),
        }
    }

    pub fn id(&self) -> Uid {
        self.id
    }

    pub fn info_id(&self, settings: &Settings) -> Uid {
        Uid {
            first: self.id.first,
            second: settings.fingerprint(),
        }
    }

    pub fn info(&self, address: SocketAddr, settings: &Settings) -> ClientDbInfo {
        ClientDbInfo {
            grv_proxies: vec![GrvProxyInterface {
                process_id: None,
                provisional: Flag::Off,
                get_read_version: RequestStream::at(address, self.grv_proxy),
            }],
            commit_proxies: vec![CommitProxyInterface {
                process_id: None,
                provisional: Flag::Off,
                commit: RequestStream::at(address, self.commit_proxy),
            }],
            id: self.info_id(settings),
            forward: None,
            history: settings
                .global_config
                .iter()
                .map(|_| VersionHistory {
                    mutations: Vec::new(),
                    version: settings.global_config_version(),
                })
                .collect(),
            tenant_mode: TenantMode {
                mode: settings.tenant_mode,
            },
            encrypt_key_proxy: None,
            cluster_id: settings.cluster_id,
            cluster_type: 0,
            metacluster_name: None,
        }
    }

    pub fn leader(&self, address: SocketAddr) -> LeaderInfo {
        let stream = |index| RequestStream::at(address, self.controller.adjusted(index));
        let controller = ClusterControllerClientInterface {
            client: ClusterInterface {
                open_database: stream(0),
                failure_monitoring: stream(1),
                database_status: stream(2),
                ping: stream(3),
                get_client_workers: stream(4),
                force_recovery: stream(5),
                move_shard: stream(6),
                repair_system_data: stream(7),
                split_shard: stream(8),
                trigger_audit: stream(9),
            },
        };
        let version = ProtocolVersion::CURRENT.0.to_le_bytes();
        LeaderInfo {
            change_id: self.id,
            serialized_info: [&version, encode(&controller).written()].concat().into(),
            forward: Flag::Off,
        }
    }

    pub fn storage_server(&self, address: SocketAddr) -> StorageServerInterface {
        let entry = |key: &'static str, value: String| LocalityEntry {
            key: Bytes::from_static(key.as_bytes()),
            value: Some(Bytes::from(value)),
        };
        StorageServerInterface {
            id: self.id,
            locality: LocalityData {
                entries: vec![
                    entry("machineid", self.id.to_string()),
                    entry("processid", self.id.to_string()),
                    entry("zoneid", self.id.to_string()),
                ],
            },
            get_value: RequestStream::at(address, self.storage),
            testing_pair: None,
            accepting_requests: Flag::On,
        }
    }

    pub fn workers(&self, address: SocketAddr) -> ClientWorkers {
        let stream = |index| RequestStream::at(address, self.worker.adjusted(index));
        ClientWorkers {
            workers: vec![ClientWorkerInterface {
                reboot: stream(0),
                profiler: stream(1),
                set_failure_injection: stream(2),
            }],
        }
    }
}
