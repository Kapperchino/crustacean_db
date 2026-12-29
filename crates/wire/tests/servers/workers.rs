use crustacean_core::version::Version;
use crustacean_wire::{
    domain::Flag,
    interface::{
        cluster::*, configuration::*, database_info::RecoveryState, settings::*, worker::*,
    },
};

use crate::{support::*, values::*};

const COMMAND_LINE: i16 = 0;
const AUTOMATIC: i16 = 1;
const DATABASE: i16 = 2;

fn registration(size: usize) -> RegisterWorkerRequest {
    RegisterWorkerRequest {
        worker: worker(size),
        initial_class: process_class(8, AUTOMATIC),
        class: process_class(22, DATABASE),
        priority: PriorityInfo {
            class_fitness: 1,
            is_excluded: Flag::On,
            datacenter_fitness: 4,
        },
        generation: 1,
        distributor: maybe(size, distributor(size)),
        ratekeeper: maybe(size, ratekeeper(size)),
        blob_manager: maybe(size, blob_manager(size)),
        blob_migrator: maybe(size, blob_migrator(size)),
        encrypt_key_proxy: maybe(size, encrypt_key_proxy(size)),
        consistency_scan: maybe(size, consistency_scan(size)),
        issues: many(size, |index| numbered("issue", index)),
        incompatible_peers: many(size, address),
        reply: reply(4),
        degraded: Flag::On,
        last_seen_knobs: maybe(size, Version(2)),
        knob_classes: maybe(
            size,
            KnobClassSet {
                classes: many(size, |index| numbered("class", index)),
            },
        ),
        wants_database_info: Flag::On,
        recovered_disk_files: Flag::Off,
        broadcasts: BroadcastInterface {
            id: uid(764),
            snapshot: stream(760),
            changes: stream(761),
            registered: stream(762),
            ready: stream(763),
        },
        cluster: maybe(size, uid(3)),
    }
}

fn reports(golden: &mut Golden) {
    golden.message(
        "priority",
        EventLogRequest {
            wants_last_error: Flag::Off,
            name: text("event"),
            reply: reply(5),
        },
    );
    golden.each_answer("event", |size| EventFields {
        fields: many(size, |index| EventField {
            name: format!("Name{index}"),
            value: format!("Value{index}"),
        }),
    });
    golden.message(
        "last_error",
        EventLogRequest {
            wants_last_error: Flag::On,
            name: text(""),
            reply: reply(31),
        },
    );
    golden.message(
        "disk_stores",
        DiskStoreRequest {
            include_partial_stores: Flag::On,
            reply: reply(32),
        },
    );
    golden.each_answer("found_stores", |size| DiskStores {
        stores: many(size, |index| uid(33 + index as u64)),
    });
}

fn registrations(golden: &mut Golden) {
    golden.each("worker", worker);
    golden.message("controller", controller());
    golden.each_answer("workers", |size| Workers {
        workers: many(size, |index| WorkerDetails {
            worker: worker(index),
            class: process_class(1 + index as i16, COMMAND_LINE),
            degraded: on_at(1, index),
            recovered_disk_files: off_at(1, index),
        }),
    });
    golden.message(
        "get_workers",
        GetWorkersRequest {
            flags: 6,
            reply: reply(7),
        },
    );
    golden.answer(
        "registered",
        RegisterWorkerReply {
            class: process_class(1, DATABASE),
            priority: PriorityInfo {
                class_fitness: 0,
                is_excluded: Flag::On,
                datacenter_fitness: 5,
            },
        },
    );
    golden.each("register", registration);
    golden.message(
        "register_classless",
        RegisterWorkerRequest {
            knob_classes: Some(KnobClassSet {
                classes: Vec::new(),
            }),
            ..registration(1)
        },
    );
    golden.each("register_master", |size| RegisterMasterRequest {
        id: uid(8),
        locality: locality(size),
        log_system: log_system(size.min(1)),
        commit_proxies: many(size, commit_proxy),
        grv_proxies: many(size, grv_proxy),
        resolvers: many(size, resolver),
        recovery_count: 9,
        registration_count: 10,
        configuration: maybe(size, configuration(size)),
        prior_committed_logs: many(size, |index| uid(11 + index as u64)),
        recovery_state: RecoveryState::AllLogsRecruited,
        recovery_stalled: Flag::On,
        reply: reply(14),
    });
    golden.each("update_health", |size| UpdateWorkerHealthRequest {
        address: address(4),
        degraded_peers: many(size, address),
        disconnected_peers: many(size, |index| address(index + 1)),
        recovered_peers: many(size, |index| address(index + 2)),
    });
    golden.message(
        "rejoin_log",
        TLogRejoinRequest {
            log: tlog(2),
            reply: reply(15),
        },
    );
    golden.answer(
        "log_rejoined",
        TLogRejoinReply {
            master_is_recovered: Flag::On,
        },
    );
    golden.message(
        "backup_done",
        BackupWorkerDoneRequest {
            worker: uid(16),
            backup_epoch: 17,
            reply: reply(18),
        },
    );
    golden.message(
        "get_encryption_mode",
        EncryptionModeRequest {
            log: uid(19),
            reply: reply(20),
        },
    );
    golden.answer(
        "encryption_mode",
        EncryptionModeReply {
            kind: EncryptionKind::DomainAware,
        },
    );
}

fn orders(golden: &mut Golden) {
    golden.message("dump_traces", TraceBatchDumpRequest { reply: reply(21) });
    golden.message(
        "execute",
        ExecuteRequest {
            reply: reply(22),
            payload: text("command"),
        },
    );
    golden.message(
        "snapshot",
        WorkerSnapshotRequest {
            reply: reply(24),
            command: text("payload"),
            snapshot: uid(23),
            role: text("storage"),
        },
    );
    golden.message(
        "loaded_ping",
        LoadedPingRequest {
            id: uid(25),
            load_reply: Flag::On,
            payload: text("load"),
            reply: reply(26),
        },
    );
    golden.answer(
        "loaded",
        LoadedReply {
            payload: text("reply"),
            id: uid(27),
        },
    );
    golden.message(
        "coordination_ping",
        CoordinationPing {
            controller: uid(28),
            step: 29,
        },
    );
    golden.message(
        "metrics_rate",
        SetMetricsLogRateRequest {
            logs_per_second: 30,
        },
    );
}

fn operations(golden: &mut Golden) {
    golden.each("move_shard", |size| MoveShardRequest {
        range: key_range(0),
        addresses: many(size, address),
        reply: reply(36),
    });
    golden.message(
        "repair_system_data",
        RepairSystemDataRequest { reply: reply(37) },
    );
    golden.each_answer("shards_split", |size| SplitShardReply {
        shards: many(size, key_range),
    });
    golden.message(
        "split_shard",
        SplitShardRequest {
            range: key_range(1),
            count: 38,
            reply: reply(39),
        },
    );
    golden.message(
        "profile",
        ProfilerRequest {
            reply: reply(41),
            kind: ProfilerKind::GprofHeap,
            action: ProfilerAction::Run,
            duration: 40,
            output_file: text("profile.out"),
        },
    );
    golden.each("inject_failures", |size| SetFailureInjection {
        reply: reply(46),
        disk_failure: maybe(
            size,
            DiskFailure {
                stall_interval: 42.5,
                stall_period: 43.5,
                throttle_period: 44.5,
            },
        ),
        bit_flips: maybe(size, BitFlips { percent: 45.5 }),
    });
}

#[test]
fn workers() {
    let mut golden = Golden::load(
        "workers/",
        "servers/workers.txt",
        include_str!("recorded/workers.txt"),
    );
    [registrations, reports, orders, operations]
        .iter()
        .for_each(|group| group(&mut golden));
    golden.finish();
}
