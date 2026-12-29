use crustacean_core::version::Version;
use crustacean_wire::{
    domain::Flag,
    interface::{
        audit::*, checkpoint::*, feeds::*, log::StorageBytes, proxy::*, settings::*, storage::*,
        storage_state::*,
    },
};

use crate::{support::*, values::*};

fn interfaces(golden: &mut Golden) {
    let server = StorageServerInterface {
        id: uid(1),
        locality: locality(0),
        get_value: stream(2),
        testing_pair: None,
        accepting_requests: Flag::Off,
    };
    golden.answer(
        "storage_endpoints",
        endpoints([
            server.get_key(),
            server.get_key_values(),
            server.get_shard_state(),
            server.wait_metrics(),
            server.split_metrics(),
            server.get_storage_metrics(),
            server.wait_failure(),
            server.get_queuing_metrics(),
            server.get_store_type(),
            server.watch_value(),
            server.get_read_hot_ranges(),
            server.get_range_split_points(),
            server.get_key_values_stream(),
            server.get_mapped_key_values(),
            server.change_feed_stream(),
            server.overlapping_change_feeds(),
            server.change_feed_pop(),
            server.change_feed_version_update(),
            server.checkpoint(),
            server.fetch_checkpoint(),
            server.fetch_checkpoint_key_values(),
            server.update_commit_cost(),
            server.audit_storage(),
            server.get_hot_shards(),
            server.get_check_sum(),
        ]),
    );
    let grv = GrvProxyInterface {
        process_id: None,
        provisional: Flag::Off,
        get_read_version: stream(3),
    };
    golden.answer(
        "grv_proxy_endpoints",
        endpoints([
            grv.wait_failure(),
            grv.get_health_metrics(),
            grv.refresh_global_config(),
        ]),
    );
    let commit = CommitProxyInterface {
        process_id: None,
        provisional: Flag::Off,
        commit: stream(4),
    };
    golden.answer(
        "commit_proxy_endpoints",
        endpoints([
            commit.get_read_version(),
            commit.get_key_locations(),
            commit.get_storage_rejoin_info(),
            commit.wait_failure(),
            commit.transaction_state(),
            commit.get_health_metrics(),
            commit.take_snapshot(),
            commit.check_exclusion_safety(),
            commit.get_shard_metrics(),
            commit.expire_idempotency_id(),
            commit.get_tenant_id(),
            commit.get_blob_granule_locations(),
        ]),
    );
}

fn state(golden: &mut Golden) {
    golden.message(
        "update_commit_cost",
        UpdateCommitCostRequest {
            ratekeeper: uid(5),
            post_time: 6.5,
            elapsed: 7.5,
            busiest_tag: text("busiest"),
            operations: 8,
            cost: 9,
            total_write_costs: 10,
            reported: Flag::On,
            reply: reply(11),
        },
    );
    golden.message(
        "get_shard_state",
        GetShardStateRequest {
            range: key_range(0),
            wait: ShardWait::Readable,
            reply: reply(12),
            include_physical_shard: Flag::On,
        },
    );
    const STATES: [ShardState; 3] = [
        ShardState::ReadWrite,
        ShardState::MovingIn,
        ShardState::Error,
    ];
    golden.each_answer("shard_state", |size| GetShardStateReply {
        first: Version(13),
        second: Version(14),
        shards: many(size, |index| StorageServerShard {
            range: key_range(index),
            version: Version(15 + index as i64),
            id: 16 + index as u64,
            desired_id: 17 + index as u64,
            state: STATES[index],
            move_in: maybe(index, uid(18 + index as u64)),
        }),
    });
    golden.message(
        "get_queuing_metrics",
        StorageQueuingMetricsRequest { reply: reply(21) },
    );
    golden.each_answer("queuing_metrics", |size| StorageQueuingMetricsReply {
        local_time: 22.5,
        instance: 23,
        bytes_durable: 24,
        bytes_input: 25,
        version: Version(30),
        storage: StorageBytes {
            free: 26,
            total: 27,
            used: 28,
            available: 29,
        },
        durable_version: Version(31),
        cpu_usage: 32.5,
        disk_usage: 33.5,
        local_rate_limit: 34.5,
        busiest_tags: many(size, |index| BusyTag {
            tag: numbered("tag", index),
            rate: 35.5 + index as f64,
            fractional_busyness: 36.5 + index as f64,
        }),
    });
    golden.message("get_hot_shards", GetHotShardsRequest { reply: reply(37) });
    golden.each_answer("hot_shards", |size| GetHotShardsReply {
        shards: many(size, key_range),
    });
    golden.each("get_check_sum", |size| GetStorageCheckSumRequest {
        ranges: many(size, |index| RangeAtVersion {
            range: key_range(index),
            version: maybe(index, Version(38 + index as i64)),
        }),
        action: maybe(size, uid(39)),
        method: 40,
        reply: reply(41),
    });
    golden.each_answer("check_sum", |size| GetStorageCheckSumReply {
        check_sums: many(size, |index| RangeCheckSum {
            range: key_range(index),
            version: Version(42 + index as i64),
            value: numbered("sum", index),
        }),
        method: 43,
    });
    golden.each("get_rejoin_info", |size| StorageServerRejoinInfoRequest {
        id: uid(44),
        datacenter: maybe(size, text("dc")),
        reply: reply(45),
    });
    golden.each_answer("rejoin_info", |size| StorageServerRejoinInfoReply {
        version: Version(46),
        tag: tag(1, 547),
        new_tag: maybe(size, tag(2, 548)),
        new_locality: Flag::On,
        history: many(size, |index| TagSince {
            version: Version(49 + index as i64),
            tag: tag(index as i8 - 5, 550 + index as u16),
        }),
        encryption: EncryptionMode {
            kind: EncryptionKind::ClusterAware,
        },
    });
    golden.message("get_store_type", reply::<StoreType>(51));
    golden.answer(
        "store_type",
        StoreType {
            kind: StoreKind::SsdShardedRocksDb,
        },
    );
}

fn audits(golden: &mut Golden) {
    golden.answer(
        "audited",
        AuditStorageState {
            id: uid(52),
            storage_server: uid(54),
            range: key_range(0),
            kind: AuditType::ValidateStorageServerShard,
            phase: AuditPhase::Failed,
            error: "inconsistent".to_owned(),
            distributor: uid(53),
            store_type: StoreType {
                kind: StoreKind::SsdRedwoodV1,
            },
        },
    );
    golden.each("audit", |size| AuditStorageRequest {
        id: uid(55),
        range: key_range(1),
        kind: AuditType::ValidateReplica,
        target_servers: many(size, |index| uid(57 + index as u64)),
        reply: reply(60),
        distributor: uid(56),
    });
    golden.message(
        "trigger_audit",
        TriggerAuditRequest {
            kind: AuditType::ValidateHighAvailability,
            range: key_range(0),
            id: uid(61),
            cancel: Flag::On,
            reply: reply(62),
            store_type: StoreType {
                kind: StoreKind::Memory,
            },
        },
    );
    golden.answer("audit_triggered", TriggeredAudit { id: uid(63) });
}

fn checkpoints(golden: &mut Golden) {
    golden.each_answer("checkpoint", |size| CheckpointMetadata {
        version: Version(64),
        ranges: many(size, key_range),
        format: CheckpointFormat::RocksDb,
        state: CheckpointState::Deleting,
        id: uid(68),
        sources: many(size, |index| uid(65 + index as u64)),
        serialized: text("serialized"),
        action: maybe(size, uid(69)),
        bytes_sample_file: maybe(size, text("sample.sst")),
        folder: text("/checkpoints/one"),
    });
    golden.each("get_checkpoint", |size| GetCheckpointRequest {
        version: Version(70),
        ranges: many(size, key_range),
        format: CheckpointFormat::DataMoveRocksColumnFamily,
        action: maybe(size, uid(71)),
        reply: reply(72),
    });
    golden.message(
        "fetch_checkpoint",
        FetchCheckpointRequest {
            checkpoint: uid(73),
            token: text("token"),
            reply: reply(74),
        },
    );
    golden.each_answer("checkpoint_part", |size| FetchCheckpointReply {
        acknowledge: maybe(size, uid(75)),
        sequence: 76,
        token: text("token"),
        data: text("data"),
    });
    golden.message(
        "fetch_checkpoint_rows",
        FetchCheckpointKeyValuesRequest {
            checkpoint: uid(77),
            range: key_range(1),
            reply: reply(78),
        },
    );
    golden.each_answer("checkpoint_rows", |size| FetchCheckpointKeyValuesReply {
        acknowledge: maybe(size, uid(79)),
        sequence: 80,
        rows: rows(size),
    });
}

fn feeds(golden: &mut Golden) {
    golden.each_answer("feed", |size| ChangeFeedStreamReply {
        acknowledge: maybe(size, uid(81)),
        sequence: 82,
        mutations: many(size, |index| VersionedMutations {
            mutations: mutations(index),
            version: Version(83 + index as i64),
            known_committed: Version(84 + index as i64),
        }),
        at_latest_version: Flag::On,
        minimum_stream_version: Version(85),
        popped_version: Version(86),
    });
    golden.each("get_feed", |size| ChangeFeedStreamRequest {
        feed: text("feed"),
        begin: Version(87),
        end: Version(88),
        range: key_range(0),
        reply: reply(91),
        span: span(),
        reply_buffer_size: 89,
        can_read_popped: Flag::Off,
        id: uid(90),
        options: maybe(size, options()),
        encrypted: Flag::On,
    });
    golden.message(
        "pop_feed",
        ChangeFeedPopRequest {
            feed: text("feed"),
            version: Version(92),
            range: key_range(0),
            reply: reply(93),
        },
    );
    golden.each_answer("overlapping_feeds", |size| OverlappingChangeFeedsReply {
        feeds: many(size, |index| OverlappingChangeFeed {
            feed: numbered("feed", index),
            range: key_range(index),
            empty_version: Version(94 + index as i64),
            stop_version: Version(95 + index as i64),
            metadata_version: Version(96 + index as i64),
        }),
        metadata_version: Version(97),
    });
    golden.message(
        "get_overlapping_feeds",
        OverlappingChangeFeedsRequest {
            range: key_range(1),
            minimum_version: Version(98),
            reply: reply(99),
        },
    );
    golden.answer(
        "feed_version_updated",
        ChangeFeedVersionUpdateReply {
            version: Version(100),
        },
    );
    golden.message(
        "update_feed_version",
        ChangeFeedVersionUpdateRequest {
            minimum_version: Version(101),
            reply: reply(102),
        },
    );
}

#[test]
fn storage() {
    let mut golden = Golden::load(
        "storage/",
        "servers/storage.txt",
        include_str!("recorded/storage.txt"),
    );
    [interfaces, state, audits, checkpoints, feeds]
        .iter()
        .for_each(|group| group(&mut golden));
    golden.finish();
}
