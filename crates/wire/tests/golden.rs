use std::{
    collections::BTreeMap,
    fmt::Debug,
    fs,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::Path,
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    protocol::{Continuation, Row},
    selector::{Anchor, KeySelector},
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_wire::{
    address::{Host, NetworkAddress, RequestStream},
    domain::Flag,
    greeting::ProtocolVersion,
    identity::Identified,
    interface::{cluster::*, common::*, coordination::*, proxy::*, storage::*, stream::*},
    packet::{decode, encode},
    reply::ReplyPromise,
    uid::Uid,
    value::Member,
};

struct Golden {
    recorded: BTreeMap<String, Bytes>,
    encoded: Vec<String>,
}

fn unhex(text: &str) -> Bytes {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
        .collect()
}

impl Golden {
    fn load() -> Self {
        Self {
            recorded: include_str!("golden.txt")
                .lines()
                .map(|line| {
                    let (name, bytes) = line.split_once(' ').unwrap();
                    (name.to_owned(), unhex(bytes))
                })
                .collect(),
            encoded: Vec::new(),
        }
    }

    fn message<M: Identified + Member + PartialEq + Debug>(&mut self, name: &str, expected: M) {
        let recorded = self.recorded.remove(name).unwrap();
        let recorded_len = recorded.len();
        assert_eq!(decode::<M>(recorded).unwrap(), expected, "{name} from C++");
        let encoded = encode(&expected).finish();
        assert_eq!(encoded.len() % 8, 0, "{name}");
        assert!(encoded.len() <= recorded_len, "{name}");
        let hex: String = encoded.iter().map(|byte| format!("{byte:02x}")).collect();
        self.encoded.push(format!("{name} {hex}\n"));
        assert_eq!(decode::<M>(encoded).unwrap(), expected, "{name} from Rust");
    }

    fn answer<M>(&mut self, name: &str, expected: M)
    where
        Result<M, ErrorCode>: Identified + Member + PartialEq + Debug,
    {
        self.message::<Result<M, ErrorCode>>(name, Ok(expected));
    }

    fn finish(self) {
        assert!(self.recorded.is_empty(), "{:?}", self.recorded.keys());
        let output = Path::new(env!("CARGO_TARGET_TMPDIR")).join("encoded.txt");
        fs::write(output, self.encoded.concat()).unwrap();
    }
}

fn text(text: &'static str) -> Bytes {
    Bytes::from_static(text.as_bytes())
}

fn uid(base: u64) -> Uid {
    Uid {
        first: base.wrapping_mul(0x0101_0101_0101_0101),
        second: base.wrapping_mul(0x1010_1010_1010_1010).wrapping_add(7),
    }
}

fn reply<T>(base: u64) -> ReplyPromise<T> {
    let Uid { first, second } = uid(base);
    ReplyPromise::to(Uid {
        first: first & !1,
        second,
    })
}

fn stream(base: u64) -> RequestStream {
    let Uid { first, second } = uid(base);
    let address = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 4500 + base as u16);
    RequestStream::at(
        address,
        Uid {
            first: first | 1,
            second,
        },
    )
}

fn range(begin: &'static str, end: &'static str) -> KeyRange {
    KeyRange::new(text(begin), text(end)).unwrap()
}

fn selector(key: &'static str, anchor: Anchor, offset: i32) -> KeySelector {
    KeySelector {
        key: text(key),
        anchor,
        offset,
    }
}

fn row(key: &'static str, value: &'static str) -> Row {
    Row {
        key: text(key),
        value: text(value),
    }
}

fn mutation(kind: u8, first: &'static str, second: &'static str) -> MutationRecord {
    MutationRecord {
        kind,
        first: text(first),
        second: text(second),
    }
}

fn span() -> SpanContext {
    SpanContext {
        trace: uid(9),
        span: 77,
        flags: 1,
    }
}

fn no_span() -> SpanContext {
    SpanContext {
        trace: Uid::default(),
        span: 0,
        flags: 0,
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

fn no_tenant() -> TenantInfo {
    TenantInfo {
        id: NO_TENANT,
        token: None,
    }
}

fn options() -> Option<ReadOptions> {
    Some(ReadOptions {
        kind: 4,
        cache_result: Flag::On,
        debug_id: Some(uid(8)),
        consistency_check_start: Some(Version(5)),
        lock_aware: Flag::On,
    })
}

fn tags() -> Option<Bytes> {
    Some(text("\x03red\x05green"))
}

fn no_versions() -> VersionVector {
    VersionVector {
        newest: Version(-1),
    }
}

fn storage() -> StorageServerInterface {
    StorageServerInterface {
        id: uid(2),
        locality: LocalityData {
            entries: vec![
                LocalityEntry {
                    key: text("machineid"),
                    value: Some(text("m1")),
                },
                LocalityEntry {
                    key: text("zoneid"),
                    value: None,
                },
            ],
        },
        get_value: stream(3),
        testing_pair: Some(uid(4)),
        accepting_requests: Flag::Off,
    }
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

fn transport(golden: &mut Golden) {
    golden.message("ping", PingRequest { reply: reply(1) });
    golden.answer("void", Void {});
    golden.message("missing", uid(5));
    golden.message::<Result<Void, _>>("failure", Err(ErrorCode::TRANSACTION_TOO_OLD));
    golden.answer("acknowledgement", Acknowledgement { bytes: 123_456 });
}

fn coordination(golden: &mut Golden) {
    golden.message(
        "get_leader",
        GetLeaderRequest {
            key: text("key"),
            known_leader: uid(1),
            reply: reply(2),
        },
    );
    golden.answer(
        "leader",
        Nomination {
            leader: Some(LeaderInfo {
                change_id: uid(3),
                serialized_info: text("serialized"),
                forward: Flag::On,
            }),
        },
    );
    golden.answer("no_leader", Nomination { leader: None });
    golden.message(
        "open_database",
        OpenDatabaseRequest {
            issues: vec![text("issue")],
            supported_versions: vec![ClientVersion {
                client: text("7.3.63"),
                source: text("abc"),
                protocol: text("fdb00b073000000"),
            }],
            trace_log_group: text("group"),
            known_client_info: uid(4),
            cluster_key: text("test:test"),
            coordinators: vec![
                NetworkAddress::public(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 4500)),
                NetworkAddress::public(SocketAddr::new(Ipv6Addr::LOCALHOST.into(), 4501)),
            ],
            reply: reply(5),
            hostnames: vec![Hostname {
                host: "localhost".to_owned(),
                service: "4500".to_owned(),
                tls: Flag::Off,
            }],
            internal: Flag::Off,
        },
    );
    golden.answer(
        "client_info",
        ClientDbInfo {
            grv_proxies: vec![GrvProxyInterface {
                process_id: Some(text("process")),
                provisional: Flag::On,
                get_read_version: stream(6),
            }],
            commit_proxies: vec![CommitProxyInterface {
                process_id: None,
                provisional: Flag::Off,
                commit: stream(7),
            }],
            id: uid(8),
            forward: Some(text("elsewhere")),
            history: vec![VersionHistory {
                mutations: vec![mutation(0, "a", "b")],
                version: Version(44),
            }],
            tenant_mode: TenantMode { mode: 1 },
            encrypt_key_proxy: None,
            cluster_id: uid(10),
            cluster_type: 0,
            metacluster_name: Some(text("meta")),
        },
    );
    golden.message("get_protocol", ProtocolInfoRequest { reply: reply(11) });
    golden.answer(
        "protocol",
        ProtocolInfoReply {
            version: ProtocolVersion::CURRENT.0,
        },
    );
    golden.message("get_mutable", DescriptorMutableRequest { reply: reply(12) });
    golden.answer("mutable", DescriptorMutableReply { mutable: Flag::On });
}

fn versions(golden: &mut Golden) {
    golden.message(
        "get_read_version",
        GetReadVersionRequest {
            transaction_count: 3,
            flags: 1,
            tags: vec![TagCount {
                tag: text("tag"),
                count: 5,
            }],
            debug_id: Some(uid(1)),
            reply: reply(2),
            span: span(),
            max_version: Version(90),
        },
    );
    golden.answer(
        "read_version",
        GetReadVersionReply {
            process_busy_time: 6,
            version: Version(7),
            locked: Flag::On,
            metadata_version: Some(text("0123456789")),
            tag_throttles: vec![TagThrottle {
                tag: text("slow"),
                limits: ThrottleLimits {
                    tps_rate: 2.5,
                    expiration: 4.0,
                },
            }],
            mid_shard_size: 8,
            default_throttled: Flag::Off,
            batch_throttled: Flag::On,
            version_vector: no_versions(),
            proxy: uid(3),
            tag_throttled_duration: 1.5,
        },
    );
    golden.message(
        "get_locations",
        KeyLocationsRequest {
            begin: text("begin"),
            end: Some(text("end")),
            limit: 100,
            reverse: Flag::On,
            reply: reply(4),
            span: span(),
            tenant: tenant(),
            minimum_tenant_version: Version(9),
        },
    );
    golden.answer(
        "locations",
        KeyLocationsReply {
            shards: vec![Shard {
                range: range("a", "b"),
                servers: vec![storage()],
            }],
            testing_pairs: vec![TestingPair {
                server: uid(5),
                pair: storage(),
            }],
            server_tags: vec![ServerTag {
                server: uid(6),
                tag: Tag {
                    locality: Locality::REMOTE_LOG,
                    id: 517,
                },
            }],
        },
    );
}

fn commits(golden: &mut Golden) {
    golden.message(
        "commit",
        CommitTransactionRequest {
            transaction: CommitTransaction {
                read_conflicts: vec![range("a", "c")],
                write_conflicts: vec![KeyRange::single(text("b"))],
                mutations: vec![
                    mutation(0, "k", "v"),
                    mutation(1, "k\0", ""),
                    mutation(2, "n", "1234"),
                ],
                read_snapshot: Version(1000),
                report_conflicting_keys: Flag::On,
                lock_aware: Flag::On,
                span: Some(span()),
                tenants: None,
            },
            reply: reply(7),
            flags: 5,
            debug_id: Some(uid(8)),
            cost: Some(CommitCostEstimate {
                operations: 2,
                write_costs: 3,
                clear_costs: vec![ClearCost { index: 1, cost: 4 }],
                expensive_estimates: 5,
            }),
            tags: tags(),
            span: span(),
            tenant: tenant(),
            idempotency_id: text("0123456789abcdef"),
        },
    );
    golden.message(
        "blank_commit",
        CommitTransactionRequest {
            transaction: CommitTransaction {
                read_conflicts: Vec::new(),
                write_conflicts: Vec::new(),
                mutations: Vec::new(),
                read_snapshot: Version(0),
                report_conflicting_keys: Flag::Off,
                lock_aware: Flag::Off,
                span: None,
                tenants: None,
            },
            reply: reply(9),
            flags: 0,
            debug_id: None,
            cost: None,
            tags: None,
            span: no_span(),
            tenant: no_tenant(),
            idempotency_id: Bytes::new(),
        },
    );
    golden.answer(
        "committed",
        CommitId {
            version: Version(-1),
            batch: 258,
            metadata_version: Some(text("meta")),
            conflicting_ranges: Some(vec![3, 1]),
        },
    );
    golden.message(
        "expire",
        ExpireIdempotencyId {
            commit_version: Version(5),
            batch_high_byte: 6,
            tenant: tenant(),
        },
    );
}

fn administration(golden: &mut Golden) {
    golden.message(
        "get_tenant",
        TenantIdRequest {
            reply: reply(10),
            name: text("name"),
            minimum_tenant_version: Version(7),
        },
    );
    golden.answer("tenant", TenantIdReply { id: 99 });
    golden.message(
        "get_health",
        HealthMetricsRequest {
            reply: reply(11),
            detailed: Flag::On,
        },
    );
    golden.answer(
        "health",
        HealthMetricsReply {
            serialized: HealthMetricsReply::idle().serialized,
        },
    );
    golden.message(
        "get_shard_metrics",
        ShardMetricsRequest {
            range: range("a", "z"),
            limit: 10,
            reply: reply(12),
        },
    );
    golden.answer(
        "shard_metrics",
        ShardMetricsReply {
            shards: vec![ShardMetrics {
                bytes: 5,
                begin: text("a"),
                bytes_per_ksecond: 6,
            }],
        },
    );
    golden.message(
        "get_exclusion_safety",
        ExclusionSafetyRequest {
            exclusions: vec![Exclusion {
                ip: Host {
                    ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
                },
                port: 4500,
            }],
            reply: reply(13),
        },
    );
    golden.answer("exclusion_safety", ExclusionSafetyReply { safe: Flag::On });
    golden.message(
        "take_snapshot",
        SnapshotRequest {
            command: Bytes::from("snap"),
            id: uid(15),
            reply: reply(16),
            debug_id: Some(uid(17)),
        },
    );
    golden.message(
        "get_global_config",
        GlobalConfigRequest {
            last_known: Version(14),
            reply: reply(14),
        },
    );
    golden.answer(
        "global_config",
        GlobalConfigReply {
            entries: RangeResult {
                rows: vec![row("key", "value")],
                more: Continuation::More,
                read_through: Some(text("key")),
                read_to_begin: Flag::Off,
                read_through_end: Flag::Off,
            },
            version: Version(15),
        },
    );
}

fn points(golden: &mut Golden) {
    golden.message(
        "get_value",
        GetValueRequest {
            key: text("key"),
            version: Version(5),
            tags: tags(),
            reply: reply(1),
            span: span(),
            tenant: tenant(),
            options: options(),
            commit_versions: VersionVector { newest: Version(9) },
        },
    );
    golden.answer(
        "value",
        GetValueReply {
            penalty: 1.25,
            error: None,
            value: Some(text("value")),
            cached: Flag::On,
        },
    );
    golden.answer(
        "failed_value",
        GetValueReply {
            penalty: 1.0,
            error: Some(ErrorCode(1001)),
            value: None,
            cached: Flag::Off,
        },
    );
    golden.message(
        "get_key",
        GetKeyRequest {
            selector: selector("key", Anchor::AfterKey, -3),
            version: Version(6),
            tags: tags(),
            reply: reply(2),
            span: span(),
            tenant: tenant(),
            options: options(),
            commit_versions: no_versions(),
        },
    );
    golden.answer(
        "key",
        GetKeyReply {
            penalty: 2.0,
            error: None,
            selector: selector("found", Anchor::AfterKey, 0),
            cached: Flag::Off,
        },
    );
    golden.message(
        "watch",
        WatchValueRequest {
            key: text("key"),
            value: Some(text("value")),
            version: Version(17),
            tags: tags(),
            debug_id: Some(uid(8)),
            reply: reply(9),
            span: span(),
            tenant: tenant(),
        },
    );
    golden.answer(
        "changed",
        WatchValueReply {
            version: Version(18),
            cached: Flag::On,
        },
    );
}

fn ranges(golden: &mut Golden) {
    let [begin, end] = [
        selector("a", Anchor::BeforeKey, 1),
        selector("b", Anchor::AfterKey, 1),
    ];
    let rows = || Rows(vec![row("first", "1"), row("second", "")]);
    golden.message(
        "get_range",
        GetKeyValuesRequest {
            begin: begin.clone(),
            end: end.clone(),
            version: Version(7),
            limit: -10,
            byte_limit: 80_000,
            tags: tags(),
            reply: reply(3),
            span: span(),
            tenant: tenant(),
            options: options(),
            commit_versions: no_versions(),
        },
    );
    golden.answer(
        "range",
        GetKeyValuesReply {
            penalty: 1.0,
            error: None,
            rows: rows(),
            version: Version(8),
            more: Continuation::More,
            cached: Flag::Off,
        },
    );
    golden.message(
        "get_stream",
        KeyValuesStreamRequest {
            begin: begin.clone(),
            end: end.clone(),
            version: Version(9),
            limit: 11,
            byte_limit: 12,
            tags: None,
            reply: ReplyPromise::to(LOCAL_STREAM),
            span: span(),
            tenant: no_tenant(),
            options: None,
            commit_versions: no_versions(),
        },
    );
    golden.answer(
        "stream",
        KeyValuesStreamReply {
            acknowledge: Some(uid(5)),
            sequence: 6,
            rows: rows(),
            version: Version(8),
            more: Continuation::More,
            cached: Flag::Off,
        },
    );
    golden.message(
        "get_mapped",
        GetMappedKeyValuesRequest {
            begin: begin.clone(),
            end: end.clone(),
            mapper: text("mapper"),
            version: Version(13),
            limit: 14,
            byte_limit: 15,
            tags: None,
            reply: reply(7),
            span: span(),
            tenant: tenant(),
            options: None,
            commit_versions: no_versions(),
        },
    );
    golden.answer(
        "mapped",
        GetMappedKeyValuesReply {
            penalty: 1.0,
            error: None,
            rows: vec![
                MappedRow {
                    row: row("index", "entry"),
                    mapped: Mapped::Value(MappedValue {
                        key: text("record"),
                        result: Some(text("value")),
                    }),
                },
                MappedRow {
                    row: row("index", "entry"),
                    mapped: Mapped::Range(MappedRange {
                        begin,
                        end,
                        result: RangeResult {
                            rows: vec![row("key", "value")],
                            more: Continuation::Exhausted,
                            read_through: None,
                            read_to_begin: Flag::Off,
                            read_through_end: Flag::Off,
                        },
                    }),
                },
            ],
            version: Version(16),
            more: Continuation::Exhausted,
            cached: Flag::Off,
        },
    );
}

fn measurements(golden: &mut Golden) {
    golden.message(
        "wait_metrics",
        WaitMetricsRequest {
            range: range("a", "b"),
            minimum: metrics(10),
            maximum: metrics(20),
            reply: reply(1),
            tenant: tenant(),
            minimum_version: Version(5),
        },
    );
    golden.answer("metrics", metrics(30));
    golden.message(
        "split_metrics",
        SplitMetricsRequest {
            range: range("a", "b"),
            limits: metrics(1),
            used: metrics(2),
            estimated: metrics(3),
            is_last_shard: Flag::On,
            reply: reply(2),
            minimum_split_bytes: Some(40),
        },
    );
    golden.answer(
        "splits",
        SplitMetricsReply {
            splits: vec![text("middle")],
            used: metrics(4),
            more: Continuation::More,
        },
    );
    golden.message(
        "split_range",
        SplitRangeRequest {
            range: range("a", "b"),
            chunk_size: 1000,
            reply: reply(3),
            tenant: tenant(),
        },
    );
    golden.answer(
        "split_points",
        SplitRangeReply {
            split_points: vec![text("point")],
        },
    );
    golden.message(
        "read_hot",
        ReadHotRangesRequest {
            range: range("a", "b"),
            reply: reply(4),
            kind: 2,
            chunk_count: 5,
        },
    );
    golden.answer(
        "hot_ranges",
        ReadHotRangesReply {
            ranges: vec![ReadHotRange {
                range: range("a", "b"),
                density: 2.0,
                read_bandwidth: 8.0,
                bytes: 4,
                read_operations: 16.0,
            }],
        },
    );
    golden.message(
        "get_storage_metrics",
        StorageMetricsRequest { reply: reply(5) },
    );
    golden.answer(
        "storage_metrics",
        StorageMetricsReply {
            load: metrics(1),
            available: metrics(2),
            capacity: metrics(3),
            bytes_input_rate: 4.0,
            version_lag: 5,
            last_update: 6.0,
            bytes_durable: 7,
            bytes_input: 8,
        },
    );
}

fn cluster(golden: &mut Golden) {
    golden.message(
        "cluster_controller",
        ClusterControllerClientInterface {
            client: ClusterInterface {
                open_database: stream(1),
                failure_monitoring: stream(2),
                database_status: stream(3),
                ping: stream(4),
                get_client_workers: stream(5),
                force_recovery: stream(6),
                move_shard: stream(7),
                repair_system_data: stream(8),
                split_shard: stream(9),
                trigger_audit: stream(10),
            },
        },
    );
    golden.message("get_status", StatusRequest { reply: reply(11) });
    golden.answer(
        "status",
        StatusReply {
            document: r#"{"client":{}}"#.to_owned(),
        },
    );
    golden.message("get_workers", ClientWorkersRequest { reply: reply(12) });
    golden.answer(
        "workers",
        ClientWorkers {
            workers: vec![ClientWorkerInterface {
                reboot: stream(13),
                profiler: stream(14),
                set_failure_injection: stream(15),
            }],
        },
    );
    golden.message(
        "reboot",
        RebootRequest {
            delete_data: Flag::On,
            check_data: Flag::Off,
            wait_for_duration: 16,
        },
    );
    golden.message(
        "force_recovery",
        ForceRecoveryRequest {
            datacenter: text("dc"),
            reply: reply(17),
        },
    );
}

const LOCAL_STREAM: Uid = Uid {
    first: 0x6ad4_7cd7_750b_5fd7,
    second: 0x8f06_4be9_0000_0019,
};

#[test]
fn every_message_matches_the_cpp_serializer() {
    let mut golden = Golden::load();
    [
        transport,
        coordination,
        versions,
        commits,
        administration,
        points,
        ranges,
        measurements,
        cluster,
    ]
    .iter()
    .for_each(|group| group(&mut golden));
    golden.finish();
}
