use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};

use bytes::Bytes;
use crustacean_core::{
    key::KeyRange,
    protocol::Row,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_wire::{
    address::{AddressList, Endpoint, NetworkAddress, RequestStream},
    domain::Flag,
    identity::Identified,
    interface::{
        blob_manager::{BlobManagerInterface, BlobMigratorInterface},
        cluster::{ClientWorkerInterface, ClusterInterface},
        common::{LocalityData, LocalityEntry, ReadOptions},
        consistency_scan::ConsistencyScanInterface,
        coordination::EncryptKeyProxyInterface,
        distributor::DataDistributorInterface,
        log::TLogInterface,
        log_system::*,
        master::MasterInterface,
        proxy::{CommitProxyInterface, Exclusion, GrvProxyInterface, MutationRecord},
        ratekeeper::RatekeeperInterface,
        replication::ReplicationPolicy,
        resolver::ResolverInterface,
        settings::{LogFormat, LogVersion, RawConfiguration},
        worker::{
            ControllerInterface, MissedEndpoints, ProcessClass, TesterInterface, WorkerInterface,
        },
    },
    uid::Uid,
};

use crate::support::*;

const PRIVATE: u16 = 1;
const TLS: u16 = 2;

pub fn on_at(raised: usize, index: usize) -> Flag {
    match index == raised {
        true => Flag::On,
        false => Flag::Off,
    }
}

pub fn off_at(lowered: usize, index: usize) -> Flag {
    match index == lowered {
        true => Flag::Off,
        false => Flag::On,
    }
}

pub fn secure(index: usize) -> NetworkAddress {
    let ip = Ipv4Addr::from(0x0a00_0001 + index as u32);
    NetworkAddress {
        flags: TLS,
        ..NetworkAddress::public(SocketAddr::new(ip.into(), 4600 + index as u16))
    }
}

fn local(index: usize) -> Ipv6Addr {
    Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, index as u16)
}

pub fn address(index: usize) -> NetworkAddress {
    match index % 2 {
        0 => secure(index),
        _ => NetworkAddress {
            flags: PRIVATE,
            from_hostname: Flag::On,
            ..NetworkAddress::public(SocketAddr::new(local(index).into(), 4600 + index as u16))
        },
    }
}

pub fn reachable(index: usize) -> Endpoint {
    Endpoint {
        addresses: AddressList {
            primary: NetworkAddress::public(SocketAddr::new(local(9).into(), 4700 + index as u16)),
            secondary: Some(NetworkAddress {
                port: 4800 + index as u16,
                ..secure(8)
            }),
        },
        token: stream_token(40 + index as u64),
    }
}

pub fn endpoints<const N: usize>(streams: [RequestStream; N]) -> MissedEndpoints {
    MissedEndpoints {
        endpoints: streams.map(|stream| stream.endpoint).into(),
    }
}

pub fn locality(size: usize) -> LocalityData {
    LocalityData {
        entries: many(size, |index| LocalityEntry {
            key: numbered("place", index),
            value: Some(numbered("name", index)).filter(|_| index != 1),
        }),
    }
}

pub fn key_range(index: usize) -> KeyRange {
    match index {
        1 => range("key", "key\0"),
        _ => KeyRange::new(numbered("begin", index), numbered("end", index)).unwrap(),
    }
}

pub fn tags(size: usize) -> Vec<Tag> {
    many(size, |index| Tag {
        locality: Locality(index as i8 - 5),
        id: 300 + index as u16,
    })
}

pub fn tag(locality: i8, id: u16) -> Tag {
    Tag {
        locality: Locality(locality),
        id,
    }
}

pub fn mutations(size: usize) -> Vec<MutationRecord> {
    many(size, |index| match index % 3 {
        0 => MutationRecord {
            kind: 0,
            first: numbered("key", index),
            second: numbered("value", index),
        },
        1 => mutation(1, "k\0", ""),
        _ => MutationRecord {
            kind: 2,
            first: numbered("counter", index),
            second: text("1234"),
        },
    })
}

pub fn rows(size: usize) -> Vec<Row> {
    many(size, |index| Row {
        key: numbered("key", index),
        value: numbered("value", index),
    })
}

pub fn options() -> ReadOptions {
    ReadOptions {
        kind: 4,
        cache_result: Flag::On,
        debug_id: Some(uid(8)),
        consistency_check_start: Some(Version(5)),
        lock_aware: Flag::On,
    }
}

pub fn tlog(index: usize) -> TLogInterface {
    let base = index as u64;
    TLogInterface {
        id: uid(600 + base),
        shared_log: uid(610 + base),
        locality: locality(index),
        peek: stream(620 + base),
    }
}

pub fn backup_worker(index: usize) -> BackupInterface {
    BackupInterface {
        wait_failure: stream(630 + index as u64),
        locality: locality(index),
    }
}

pub fn policy(index: usize) -> ReplicationPolicy {
    let across = |count, attribute, each| ReplicationPolicy::Across {
        count,
        attribute: text(attribute),
        each: Box::new(each),
    };
    let zones = || across(3, "zoneid", ReplicationPolicy::One);
    match index % 4 {
        0 => ReplicationPolicy::Unset,
        1 => ReplicationPolicy::One,
        2 => zones(),
        _ => ReplicationPolicy::All(vec![
            across(2, "dcid", zones()),
            ReplicationPolicy::One,
            zones(),
        ]),
    }
}

fn known_log(log: TLogInterface) -> KnownTLog {
    KnownTLog {
        id: log.id,
        interface: Some(log),
    }
}

fn pseudo_localities(size: usize) -> Vec<Locality> {
    many(size, |index| Locality(index as i8 - 8))
}

pub fn log_set(size: usize) -> TLogSet {
    TLogSet {
        logs: many(size, |index| match index {
            1 => KnownTLog {
                interface: None,
                id: uid(640),
            },
            _ => known_log(tlog(index)),
        }),
        log_routers: many(size, |index| match index {
            0 => KnownTLog {
                interface: None,
                id: uid(641),
            },
            _ => known_log(tlog(index)),
        }),
        write_anti_quorum: 643,
        replication_factor: 644,
        policy: policy(size),
        localities: many(size, locality),
        is_local: off_at(1, size),
        locality: Locality(-5),
        start_version: Version(645),
        satellite_tag_locations: many(size, |index| many(index, |place| 646 + place as i32)),
        log_version: LogVersion {
            format: LogFormat::V7,
        },
        backup_workers: many(size, |index| match index {
            2 => KnownBackupWorker {
                interface: None,
                id: uid(642),
            },
            _ => KnownBackupWorker {
                interface: Some(backup_worker(index)),
                id: stream_token(630 + index as u64),
            },
        }),
    }
}

pub fn old_logs(size: usize) -> OldTLogConfiguration {
    OldTLogConfiguration {
        log_sets: many(size, log_set),
        epoch_begin: Version(650),
        epoch_end: Version(651),
        log_router_tags: 653,
        pseudo_localities: pseudo_localities(size),
        transaction_state_tags: 654,
        epoch: 655,
        recover_at: Version(652),
    }
}

pub fn log_system(size: usize) -> LogSystemConfig {
    LogSystemConfig {
        kind: LogSystemKind::TagPartitioned,
        log_sets: many(size, log_set),
        log_router_tags: 661,
        old_logs: many(size, old_logs),
        expected_log_sets: 663,
        recruitment: uid(664),
        stopped: Flag::On,
        recovered_at: maybe(size, Version(665)),
        pseudo_localities: pseudo_localities(size),
        transaction_state_tags: 662,
        epoch: 660,
        oldest_backup_epoch: 666,
    }
}

pub fn resolver(index: usize) -> ResolverInterface {
    let base = index as u64;
    ResolverInterface {
        id: uid(20 + base),
        locality: locality(index),
        resolve: stream(30 + base),
        metrics: stream(40 + base),
        split: stream(50 + base),
        wait_failure: stream(60 + base),
        transaction_state: stream(70 + base),
    }
}

pub fn commit_proxy(index: usize) -> CommitProxyInterface {
    CommitProxyInterface {
        process_id: maybe(index, numbered("process", index)),
        provisional: on_at(1, index),
        commit: stream(80 + index as u64),
    }
}

pub fn grv_proxy(index: usize) -> GrvProxyInterface {
    GrvProxyInterface {
        process_id: maybe(index, numbered("process", index)),
        provisional: on_at(1, index),
        get_read_version: stream(90 + index as u64),
    }
}

pub fn master(index: usize) -> MasterInterface {
    MasterInterface {
        locality: locality(index),
        wait_failure: stream(1 + index as u64),
    }
}

pub fn distributor(index: usize) -> DataDistributorInterface {
    DataDistributorInterface {
        wait_failure: stream(701),
        halt: stream(702),
        locality: locality(index),
        id: uid(700),
        snapshot: stream(703),
        check_exclusion_safety: stream(704),
        get_metrics: stream(705),
        split_range: stream(706),
        get_wiggler_state: stream(707),
        trigger_audit: stream(708),
        get_tenants_over_quota: stream(709),
    }
}

pub fn ratekeeper(index: usize) -> RatekeeperInterface {
    RatekeeperInterface {
        wait_failure: stream(711),
        get_rate_info: stream(712),
        halt: stream(713),
        report_commit_costs: stream(714),
        locality: locality(index),
        id: uid(710),
    }
}

pub fn blob_manager(index: usize) -> BlobManagerInterface {
    BlobManagerInterface {
        wait_failure: stream(722),
        halt: stream(723),
        halt_granules: stream(724),
        check_exclusion_safety: stream(725),
        get_blocked: stream(726),
        locality: locality(index),
        id: uid(720),
        epoch: 721,
    }
}

pub fn blob_migrator(index: usize) -> BlobMigratorInterface {
    BlobMigratorInterface {
        locality: locality(index),
        id: Uid {
            first: 730,
            second: u64::from(BlobMigratorInterface::IDENTIFIER),
        },
        halt: stream(731),
        wait_failure: stream(732),
    }
}

pub fn consistency_scan(index: usize) -> ConsistencyScanInterface {
    ConsistencyScanInterface {
        wait_failure: stream(741),
        halt: stream(742),
        locality: locality(index),
        id: uid(740),
    }
}

pub fn encrypt_key_proxy(index: usize) -> EncryptKeyProxyInterface {
    EncryptKeyProxyInterface {
        locality: locality(index),
        id: uid(750),
        wait_failure: stream(751),
    }
}

pub fn worker(index: usize) -> WorkerInterface {
    let base = 2000 + 100 * index as u64;
    WorkerInterface {
        client: ClientWorkerInterface {
            reboot: stream(base),
            profiler: stream(base + 1),
            set_failure_injection: stream(base + 2),
        },
        locality: locality(index),
        log: stream(base + 3),
        sequencer: stream(base + 4),
        commit_proxy: stream(base + 5),
        grv_proxy: stream(base + 6),
        data_distributor: stream(base + 7),
        ratekeeper: stream(base + 8),
        blob_manager: stream(base + 9),
        blob_worker: stream(base + 10),
        consistency_scan: stream(base + 11),
        blob_migrator: stream(base + 12),
        resolver: stream(base + 13),
        storage: stream(base + 14),
        log_router: stream(base + 15),
        debug_ping: stream(base + 18),
        coordination_ping: stream(base + 19),
        wait_failure: stream(base + 20),
        metrics_rate: stream(base + 21),
        event_log: stream(base + 22),
        trace_batch: stream(base + 23),
        tester: TesterInterface {
            recruitments: stream(base + 28),
        },
        disk_stores: stream(base + 24),
        execute: stream(base + 25),
        snapshot: stream(base + 26),
        backup: stream(base + 16),
        encrypt_key_proxy: stream(base + 17),
        database_info: stream(base + 27),
    }
}

pub fn controller() -> ControllerInterface {
    ControllerInterface {
        client: ClusterInterface {
            open_database: stream(1000),
            failure_monitoring: stream(1001),
            database_status: stream(1002),
            ping: stream(1003),
            get_client_workers: stream(1004),
            force_recovery: stream(1005),
            move_shard: stream(1006),
            repair_system_data: stream(1007),
            split_shard: stream(1008),
            trigger_audit: stream(1009),
        },
        recruit: stream(1010),
        recruit_remote: stream(1011),
        recruit_storage: stream(1012),
        recruit_blob_worker: stream(1013),
        register_worker: stream(1014),
        get_workers: stream(1015),
        register_master: stream(1016),
        get_database_info: stream(1017),
        update_worker_health: stream(1018),
        rejoin_log: stream(1019),
        backup_worker_done: stream(1020),
        change_coordinators: stream(1021),
        get_encryption_mode: stream(1022),
    }
}

pub fn configuration(size: usize) -> RawConfiguration {
    let row = |key: &'static [u8], value| Row {
        key: Bytes::from_static(key),
        value: text(value),
    };
    let mut rows = vec![
        row(b"\xff/conf/commit_proxies", "3"),
        row(b"\xff/conf/logs", "5"),
        row(b"\xff/conf/resolvers", "2"),
    ];
    rows.truncate(size);
    RawConfiguration { rows }
}

pub fn exclusion(index: usize) -> Exclusion {
    Exclusion {
        ip: address(index).host,
        port: 4900 + index as i32,
    }
}

pub fn process_class(class: i16, source: i16) -> ProcessClass {
    ProcessClass { class, source }
}
