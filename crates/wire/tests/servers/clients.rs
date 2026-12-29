use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    protocol::Continuation,
    selector::{Anchor, KeySelector},
    version::Version,
};
use crustacean_wire::{
    domain::Flag,
    interface::{cluster::*, common::*, coordination::*, proxy::*, storage::*},
};

use crate::{support::*, values::*};

const BATCH_CAUSAL: u32 = 1 << 24 | 1;

fn transaction_tags(size: usize) -> Option<Bytes> {
    let tags = many(size, |index| {
        let tag = numbered("tag", index);
        [&[tag.len() as u8], tag.as_ref()].concat()
    });
    maybe(size, tags.concat().into())
}

fn read_options(size: usize) -> Option<ReadOptions> {
    let several = size.saturating_sub(1);
    maybe(
        size,
        ReadOptions {
            kind: 0,
            cache_result: Flag::Off,
            debug_id: maybe(several, uid(100)),
            consistency_check_start: maybe(several, Version(101)),
            lock_aware: on_at(1, size),
        },
    )
}

fn server(index: usize) -> StorageServerInterface {
    let base = index as u64;
    StorageServerInterface {
        id: uid(110 + base),
        locality: locality(index),
        get_value: stream(120 + base),
        testing_pair: maybe(index, uid(130 + base)),
        accepting_requests: on_at(1, index),
    }
}

fn tenant() -> TenantInfo {
    TenantInfo {
        id: 12,
        token: Some(AuthorizationToken {
            signed: text("token"),
        }),
    }
}

fn selector(index: usize) -> KeySelector {
    KeySelector {
        key: numbered("selector", index),
        anchor: match index {
            1 => Anchor::AfterKey,
            _ => Anchor::BeforeKey,
        },
        offset: index as i32 - 1,
    }
}

fn more_at(one: usize, size: usize) -> Continuation {
    match size == one {
        true => Continuation::More,
        false => Continuation::Exhausted,
    }
}

fn opening(golden: &mut Golden) {
    golden.each_answer("client_workers", |size| ClientWorkers {
        workers: many(size, |index| {
            let base = index as u64;
            ClientWorkerInterface {
                reboot: stream(1 + base),
                profiler: stream(4 + base),
                set_failure_injection: stream(7 + base),
            }
        }),
    });
    golden.each("open_database", |size| OpenDatabaseRequest {
        issues: many(size, |index| numbered("issue", index)),
        supported_versions: many(size, |index| ClientVersion {
            client: numbered("7.3.", index),
            source: numbered("source", index),
            protocol: numbered("protocol", index),
        }),
        trace_log_group: text("group"),
        known_client_info: uid(10),
        cluster_key: text("test:test"),
        coordinators: many(size, address),
        reply: reply(11),
        hostnames: many(size, |index| Hostname {
            host: format!("host{index}"),
            service: (4500 + index).to_string(),
            tls: on_at(1, index),
        }),
        internal: on_at(1, size),
    });
    golden.each_answer("global_config", |size| GlobalConfigReply {
        entries: RangeResult {
            rows: rows(size),
            more: more_at(1, size),
            read_through: maybe(size, text("through")),
            read_to_begin: on_at(3, size),
            read_through_end: on_at(0, size),
        },
        version: Version(12),
    });
}

fn starting(golden: &mut Golden) {
    golden.each("get_read_version", |size| GetReadVersionRequest {
        transaction_count: 16,
        flags: BATCH_CAUSAL,
        tags: hashed(size, |index| TagCount {
            tag: numbered("tag", index),
            count: 13 + index as u32,
        }),
        debug_id: maybe(size, uid(18)),
        reply: reply(19),
        span: span(),
        max_version: Version(17),
    });
    golden.each_answer("read_version", |size| GetReadVersionReply {
        process_busy_time: 20,
        version: Version(21),
        locked: on_at(1, size),
        metadata_version: maybe(size, text("metadata")),
        tag_throttles: hashed(size, |index| TagThrottle {
            tag: numbered("tag", index),
            limits: ThrottleLimits {
                tps_rate: 23.5 + index as f64,
                expiration: 32.0 + index as f64,
            },
        }),
        mid_shard_size: 22,
        default_throttled: on_at(1, size),
        batch_throttled: off_at(1, size),
        version_vector: match size {
            0 => VersionVector::at(Version(-1)),
            _ => VersionVector {
                newest: Version(27),
                commits: vec![TagCommit {
                    tag: tag(0, 326),
                    version: Version(27),
                }],
            },
        },
        proxy: uid(25),
        tag_throttled_duration: 24.5,
    });
    golden.each("get_locations", |size| KeyLocationsRequest {
        begin: text("begin"),
        end: maybe(size, text("end")),
        limit: 28,
        reverse: on_at(1, size),
        reply: reply(30),
        span: span(),
        tenant: tenant(),
        minimum_tenant_version: Version(29),
    });
    golden.each_answer("locations", |size| KeyLocationsReply {
        shards: many(size, |index| Shard {
            range: key_range(index),
            servers: many(index, server),
        }),
        testing_pairs: many(size, |index| TestingPair {
            server: uid(31 + index as u64),
            pair: server(index),
        }),
        server_tags: many(size, |index| ServerTag {
            server: uid(34 + index as u64),
            tag: tag(index as i8 - 5, 337 + index as u16),
        }),
    });
}

fn committing(golden: &mut Golden) {
    golden.each("commit", |size| {
        let fewer = size.saturating_sub(1);
        CommitTransactionRequest {
            transaction: CommitTransaction {
                read_conflicts: many(size, key_range),
                write_conflicts: many(size, key_range),
                mutations: mutations(size),
                read_snapshot: Version(40),
                report_conflicting_keys: on_at(1, size),
                lock_aware: off_at(1, size),
                span: maybe(size, span()),
                tenants: maybe(size, many(fewer, |index| 41 + index as i64)),
            },
            reply: reply(53),
            flags: 44,
            debug_id: maybe(size, uid(45)),
            cost: maybe(
                size,
                CommitCostEstimate {
                    operations: 46,
                    write_costs: 47,
                    clear_costs: many(fewer, |index| ClearCost {
                        index: 49 + index as i32,
                        cost: 51 + index as u64,
                    }),
                    expensive_estimates: 48,
                },
            ),
            tags: transaction_tags(size),
            span: span(),
            tenant: tenant(),
            idempotency_id: text(""),
        }
    });
    golden.each_answer("committed", |size| CommitId {
        version: Version(54),
        batch: 555,
        metadata_version: maybe(size, text("metadata")),
        conflicting_ranges: maybe(
            size,
            many(size.saturating_sub(1), |index| 56 + index as i32),
        ),
    });
    golden.each("take_snapshot", |size| SnapshotRequest {
        command: text("payload"),
        id: uid(58),
        reply: reply(60),
        debug_id: maybe(size, uid(59)),
    });
    golden.each("get_exclusion_safety", |size| ExclusionSafetyRequest {
        exclusions: many(size, exclusion),
        reply: reply(61),
    });
    golden.each_answer("shard_metrics", |size| ShardMetricsReply {
        shards: many(size, |index| ShardMetrics {
            bytes: 62 + index as i64,
            begin: numbered("begin", index),
            bytes_per_ksecond: 65 + index as i64,
        }),
    });
}

fn points(golden: &mut Golden) {
    golden.each("get_value", |size| GetValueRequest {
        key: text("key"),
        version: Version(68),
        tags: transaction_tags(size),
        reply: reply(70),
        span: span(),
        tenant: tenant(),
        options: read_options(size),
        commit_versions: VersionVector::at(Version(69)),
    });
    golden.each("get_key", |size| GetKeyRequest {
        selector: selector(size),
        version: Version(71),
        tags: transaction_tags(size),
        reply: reply(73),
        span: span(),
        tenant: tenant(),
        options: read_options(size),
        commit_versions: VersionVector::at(Version(72)),
    });
    golden.each_answer("key", |size| GetKeyReply {
        penalty: 74.5,
        error: maybe(size, ErrorCode::WRONG_SHARD_SERVER),
        selector: selector(size),
        cached: on_at(1, size),
    });
    golden.each("watch", |size| WatchValueRequest {
        key: text("key"),
        value: maybe(size, text("value")),
        version: Version(94),
        tags: transaction_tags(size),
        debug_id: maybe(size, uid(95)),
        reply: reply(96),
        span: span(),
        tenant: tenant(),
    });
}

fn mapped_row(index: usize) -> MappedRow {
    let mut row = rows(1).remove(0);
    row.key = numbered("index", index);
    row.value = numbered("entry", index);
    MappedRow {
        row,
        mapped: match index {
            1 => Mapped::Range(MappedRange {
                begin: selector(0),
                end: selector(1),
                result: RangeResult {
                    rows: rows(2),
                    more: Continuation::More,
                    read_through: Some(text("through")),
                    read_to_begin: Flag::Off,
                    read_through_end: Flag::Off,
                },
            }),
            _ => Mapped::Value(MappedValue {
                key: numbered("record", index),
                result: maybe(index, text("value")),
            }),
        },
    }
}

fn ranges(golden: &mut Golden) {
    let unknown = || VersionVector::at(Version(-1));
    golden.each("get_range", |size| GetKeyValuesRequest {
        begin: selector(0),
        end: selector(1),
        version: Version(75),
        limit: 76,
        byte_limit: 77,
        tags: transaction_tags(size),
        reply: reply(78),
        span: span(),
        tenant: tenant(),
        options: read_options(size),
        commit_versions: unknown(),
    });
    golden.each_answer("range", |size| GetKeyValuesReply {
        penalty: 79.5,
        error: maybe(size, ErrorCode::TRANSACTION_TOO_OLD),
        rows: Rows(rows(size)),
        version: Version(80),
        more: more_at(1, size),
        cached: off_at(1, size),
    });
    golden.each("get_stream", |size| KeyValuesStreamRequest {
        begin: selector(0),
        end: selector(1),
        version: Version(81),
        limit: 82,
        byte_limit: 83,
        tags: transaction_tags(size),
        reply: reply(84),
        span: span(),
        tenant: tenant(),
        options: read_options(size),
        commit_versions: unknown(),
    });
    golden.each_answer("stream", |size| KeyValuesStreamReply {
        acknowledge: maybe(size, uid(85)),
        sequence: 86,
        rows: Rows(rows(size)),
        version: Version(87),
        more: more_at(1, size),
        cached: off_at(1, size),
    });
    golden.each("get_mapped", |size| GetMappedKeyValuesRequest {
        begin: selector(0),
        end: selector(1),
        mapper: text("mapper"),
        version: Version(88),
        limit: 89,
        byte_limit: 90,
        tags: transaction_tags(size),
        reply: reply(91),
        span: span(),
        tenant: tenant(),
        options: read_options(size),
        commit_versions: unknown(),
    });
    golden.each_answer("mapped", |size| GetMappedKeyValuesReply {
        penalty: 92.5,
        error: maybe(size, ErrorCode::WRONG_SHARD_SERVER),
        rows: many(size, mapped_row),
        version: Version(93),
        more: more_at(1, size),
        cached: off_at(1, size),
    });
}

fn metrics(base: i64) -> StorageMetrics {
    StorageMetrics {
        bytes: base,
        bytes_written_per_ksecond: base + 1,
        ios_per_ksecond: base + 2,
        bytes_read_per_ksecond: base + 3,
        operations_read_per_ksecond: base + 4,
    }
}

fn measuring(golden: &mut Golden) {
    golden.each("split_metrics", |size| SplitMetricsRequest {
        range: key_range(0),
        limits: metrics(200),
        used: metrics(210),
        estimated: metrics(220),
        is_last_shard: on_at(1, size),
        reply: reply(98),
        minimum_split_bytes: maybe(size, 97),
    });
    golden.each_answer("splits", |size| SplitMetricsReply {
        splits: many(size, |index| numbered("split", index)),
        used: metrics(230),
        more: more_at(1, size),
    });
    golden.each_answer("split_points", |size| SplitRangeReply {
        split_points: many(size, |index| numbered("point", index)),
    });
    golden.each_answer("hot_ranges", |size| ReadHotRangesReply {
        ranges: many(size, |index| ReadHotRange {
            range: key_range(index),
            density: 2.0 + index as f64,
            read_bandwidth: 8.0 + 4.0 * index as f64,
            bytes: 4,
            read_operations: 16.0,
        }),
    });
}

#[test]
fn clients() {
    let mut golden = Golden::load(
        "clients/",
        "servers/clients.txt",
        include_str!("recorded/clients.txt"),
    );
    [opening, starting, committing, points, ranges, measuring]
        .iter()
        .for_each(|group| group(&mut golden));
    golden.finish();
}
