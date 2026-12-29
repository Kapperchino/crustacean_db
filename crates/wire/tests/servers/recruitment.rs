use bytes::Bytes;
use crustacean_core::{tag::Locality, version::Version};
use crustacean_wire::{
    domain::Flag,
    interface::{
        blob_worker::BlobWorkerInterface, master::LifetimeToken, recruitment::*, settings::*,
        storage::StorageServerInterface, worker::WorkerInterface,
    },
};

use crate::{support::*, values::*};

const AUTOMATIC: i16 = 1;
const DATABASE: i16 = 2;

fn single(size: usize, index: usize) -> Vec<WorkerInterface> {
    many(size.min(2), |_| worker(index))
}

fn lifetime(base: u64) -> LifetimeToken {
    LifetimeToken {
        cluster_controller: uid(base),
        count: base as i64 + 1,
    }
}

fn places(name: &str, size: usize) -> Vec<Option<Bytes>> {
    many(size, |index| {
        Some(numbered(name, index)).filter(|_| index != 1)
    })
}

fn encryption(kind: EncryptionKind) -> EncryptionMode {
    EncryptionMode { kind }
}

fn store_type(kind: StoreKind) -> StoreType {
    StoreType { kind }
}

fn recruiting(golden: &mut Golden) {
    golden.each_answer("recruited", |size| RecruitFromConfigurationReply {
        logs: many(size, worker),
        satellite_logs: single(size, 3),
        commit_proxies: single(size, 4),
        grv_proxies: single(size, 5),
        resolvers: single(size, 6),
        storage_servers: single(size, 7),
        old_log_routers: single(size, 8),
        datacenter: maybe(size, text("dc")),
        satellite_fallback: Flag::On,
        backup_workers: single(size, 9),
    });
    golden.each("recruit", |size| RecruitFromConfigurationRequest {
        configuration: configuration(size),
        recruit_seed_servers: Flag::On,
        max_old_log_routers: 1,
        reply: reply(2),
    });
    golden.each_answer("remote_recruited", |size| {
        RecruitRemoteFromConfigurationReply {
            remote_logs: many(size, worker),
            log_routers: single(size, 3),
            debug_id: maybe(size, uid(3)),
        }
    });
    golden.each("recruit_remote", |size| {
        RecruitRemoteFromConfigurationRequest {
            configuration: configuration(size),
            datacenter: maybe(size, text("dc")),
            log_router_count: 4,
            excluded_workers: many(size, |index| uid(5 + index as u64)),
            debug_id: maybe(size, uid(8)),
            reply: reply(9),
        }
    });
    golden.answer(
        "storage_recruited",
        RecruitStorageReply {
            worker: worker(1),
            class: process_class(1, AUTOMATIC),
        },
    );
    golden.each("recruit_storage", |size| RecruitStorageRequest {
        excluded_machines: places("machine", size),
        excluded_addresses: many(size, exclusion),
        included_datacenters: places("dc", size),
        critical: Flag::On,
        reply: reply(10),
    });
    golden.answer(
        "blob_worker_recruited",
        RecruitBlobWorkerReply {
            worker: worker(2),
            class: process_class(19, DATABASE),
        },
    );
    golden.each("recruit_blob_worker", |size| RecruitBlobWorkerRequest {
        excluded_addresses: many(size, exclusion),
        reply: reply(11),
    });
}

fn logging(golden: &mut Golden) {
    golden.each("log", |size| InitializeTLogRequest {
        recruitment: uid(12),
        recover_from: log_system(size.min(1)),
        recover_at: Version(13),
        known_committed: Version(14),
        epoch: 15,
        recover_tags: tags(size),
        all_tags: many(size, |index| tag(index as i8, 516 + index as u16)),
        store_type: store_type(StoreKind::SsdBtreeV2),
        remote_tag: tag(-3, 519),
        locality: Locality(-2),
        is_primary: Flag::On,
        start_version: Version(20),
        log_router_tags: 21,
        reply: reply(27),
        log_version: LogVersion {
            format: LogFormat::V6,
        },
        spill_type: SpillType {
            kind: match size {
                1 => SpillKind::Value,
                _ => SpillKind::Reference,
            },
        },
        transaction_state_tags: 22,
        recovery_transaction_version: Version(23),
        old_generation_recover_at: many(size, |index| Version(24 + index as i64)),
    });
    golden.each("log_router", |size| InitializeLogRouterRequest {
        recovery_count: 28,
        router_tag: tag(-2, 529),
        start_version: Version(30),
        log_localities: many(size, locality),
        log_policy: policy(size),
        locality: Locality(3),
        reply: reply(31),
    });
    golden.answer(
        "backup_ready",
        InitializeBackupReply {
            interface: backup_worker(1),
            backup_epoch: 32,
        },
    );
    golden.each("backup", |size| InitializeBackupRequest {
        id: uid(33),
        recruited_epoch: 34,
        backup_epoch: 35,
        router_tag: tag(-2, 536),
        total_tags: 37,
        start_version: Version(38),
        end_version: maybe(size, Version(39)),
        reply: reply(40),
    });
}

fn committing(golden: &mut Golden) {
    golden.message(
        "master",
        RecruitMasterRequest {
            lifetime: lifetime(41),
            force_recovery: Flag::On,
            reply: reply(43),
        },
    );
    golden.message(
        "commit_proxy",
        InitializeCommitProxyRequest {
            master: master(1),
            master_lifetime: lifetime(44),
            recovery_count: 46,
            recovery_transaction_version: Version(47),
            first_proxy: Flag::On,
            reply: reply(49),
            encryption: encryption(EncryptionKind::ClusterAware),
            index: 548,
        },
    );
    golden.message(
        "grv_proxy",
        InitializeGrvProxyRequest {
            master: master(2),
            master_lifetime: lifetime(50),
            recovery_count: 52,
            reply: reply(53),
        },
    );
    golden.message(
        "resolver",
        InitializeResolverRequest {
            master_lifetime: lifetime(54),
            recovery_count: 56,
            commit_proxy_count: 57,
            resolver_count: 58,
            master: uid(59),
            reply: reply(60),
            encryption: encryption(EncryptionKind::DomainAware),
        },
    );
}

fn serving(golden: &mut Golden) {
    golden.message(
        "distributor",
        InitializeDataDistributorRequest {
            id: uid(61),
            reply: reply(62),
        },
    );
    golden.message(
        "ratekeeper",
        InitializeRatekeeperRequest {
            id: uid(63),
            reply: reply(64),
        },
    );
    golden.message(
        "consistency_scan",
        InitializeConsistencyScanRequest {
            id: uid(65),
            reply: reply(66),
        },
    );
    golden.message(
        "blob_manager",
        InitializeBlobManagerRequest {
            id: uid(67),
            epoch: 68,
            reply: reply(69),
        },
    );
    golden.message(
        "blob_migrator",
        InitializeBlobMigratorRequest {
            id: uid(70),
            reply: reply(71),
        },
    );
    golden.answer(
        "storage_ready",
        InitializeStorageReply {
            interface: StorageServerInterface {
                id: uid(72),
                locality: locality(0),
                get_value: stream(73),
                testing_pair: None,
                accepting_requests: Flag::Off,
            },
            added_version: Version(74),
        },
    );
    golden.each("storage", |size| InitializeStorageRequest {
        seed_tag: tag(1, 575),
        id: uid(76),
        interface: uid(77),
        store_type: store_type(StoreKind::SsdRocksDbV1),
        reply: reply(81),
        tested_server: maybe(
            size,
            TestedServer {
                server: uid(78),
                version: Version(79),
            },
        ),
        initial_cluster_version: Version(80),
        encryption: encryption(EncryptionKind::DomainAware),
    });
    golden.each_answer("blob_worker_ready", |size| InitializeBlobWorkerReply {
        interface: BlobWorkerInterface {
            id: uid(82),
            locality: locality(size),
            wait_failure: stream(83),
        },
    });
    golden.message(
        "blob_worker",
        InitializeBlobWorkerRequest {
            id: uid(84),
            interface: uid(85),
            store_type: store_type(StoreKind::MemoryRadixTree),
            reply: reply(86),
            encryption: encryption(EncryptionKind::ClusterAware),
        },
    );
    golden.message(
        "encrypt_key_proxy",
        InitializeEncryptKeyProxyRequest {
            id: uid(87),
            interface: uid(88),
            reply: reply(89),
            encryption: encryption(EncryptionKind::DomainAware),
        },
    );
}

#[test]
fn recruitment() {
    let mut golden = Golden::load(
        "recruitment/",
        "servers/recruitment.txt",
        include_str!("recorded/recruitment.txt"),
    );
    [recruiting, logging, committing, serving]
        .iter()
        .for_each(|group| group(&mut golden));
    golden.finish();
}
