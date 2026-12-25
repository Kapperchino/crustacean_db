use std::{net::SocketAddr, path::Path, sync::Arc, time::Duration};

use bytes::Bytes;
use crustacean_client::{
    attempt::{ConflictKind, Isolation},
    cluster::ConnectionString,
    database::Database,
    dialect::ApiVersion,
    options::{RetryLimit, Setting, SizeLimit, SystemKeys},
    page::PageRequest,
    scan::Limits,
    tenant::Tenant,
    transaction::Transaction,
    write::Write,
};
use crustacean_core::{
    atomic::AtomicOp,
    error::ErrorCode,
    key::KeyRange,
    mutation::{OffsetWidth, StampTemplate},
    protocol::Direction,
    selector::{Anchor, KeySelector},
};
use crustacean_server::service::serve;
use futures::future::join_all;
use tokio::{net::TcpListener, runtime::Handle, task::JoinHandle, time::timeout};

const EVERYTHING: Limits = Limits {
    rows: usize::MAX,
    bytes: usize::MAX,
};

struct Cluster {
    address: SocketAddr,
    directory: tempfile::TempDir,
    server: JoinHandle<anyhow::Result<()>>,
}

impl Cluster {
    async fn start() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self {
            address: listener.local_addr().unwrap(),
            server: launch(listener, directory.path()),
            directory,
        }
    }

    fn database(&self) -> Database {
        self.database_at(ApiVersion::LATEST)
    }

    fn database_at(&self, version: ApiVersion) -> Database {
        let cluster: ConnectionString = format!("test:test@{}", self.address).parse().unwrap();
        Database::open(Handle::current(), Ok(cluster.into()), version)
    }
}

fn launch(listener: TcpListener, directory: &Path) -> JoinHandle<anyhow::Result<()>> {
    tokio::spawn(serve(listener, directory.join("log")))
}

fn key(text: &str) -> Bytes {
    Bytes::copy_from_slice(text.as_bytes())
}

fn set(transaction: &Transaction, name: &str, value: &str) {
    transaction.attempt().write(Ok(Write::Set {
        key: key(name),
        value: key(value),
    }));
}

fn tenant(name: &str) -> Arc<Tenant> {
    Arc::new(Tenant::new(key(name)))
}

fn scan(begin: KeySelector, end: KeySelector, direction: Direction) -> PageRequest {
    PageRequest {
        begin,
        end,
        direction,
        limits: EVERYTHING,
        isolation: Isolation::Serializable,
    }
}

async fn get(transaction: &Transaction, name: &str) -> Result<Option<Bytes>, ErrorCode> {
    transaction
        .attempt()
        .get(key(name), Isolation::Serializable)
        .await
}

fn first_at_or_after(name: &str) -> KeySelector {
    KeySelector::first_at_or_after(key(name))
}

async fn keys(
    transaction: &Transaction,
    begin: &str,
    end: &str,
    direction: Direction,
) -> Vec<Bytes> {
    transaction
        .attempt()
        .get_range(scan(
            first_at_or_after(begin),
            first_at_or_after(end),
            direction,
        ))
        .await
        .unwrap()
        .rows
        .into_iter()
        .map(|row| row.key)
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_combine_local_writes_with_the_database() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    let setup = database.transaction();
    ["a", "b", "c", "d"]
        .iter()
        .for_each(|name| set(&setup, name, "old"));
    setup.commit().await.unwrap();

    let transaction = database.transaction();
    set(&transaction, "bb", "new");
    transaction.attempt().write(Ok(Write::ClearRange(
        KeyRange::new(key("c"), key("d")).unwrap(),
    )));
    transaction.attempt().write(Ok(Write::Atomic {
        op: AtomicOp::AppendIfFits,
        key: key("a"),
        operand: key("er"),
    }));
    assert_eq!(get(&transaction, "a").await, Ok(Some(key("older"))));
    assert_eq!(get(&transaction, "c").await, Ok(None));
    assert_eq!(
        keys(&transaction, "a", "z", Direction::Forward).await,
        ["a", "b", "bb", "d"].map(key)
    );
    assert_eq!(
        keys(&transaction, "a", "z", Direction::Reverse).await,
        ["d", "bb", "b", "a"].map(key)
    );
    let resolve = |anchor, offset| {
        let selector = KeySelector {
            key: key("b"),
            anchor,
            offset,
        };
        transaction
            .attempt()
            .get_key(selector, Isolation::Serializable)
    };
    assert_eq!(resolve(Anchor::AfterKey, 2).await, Ok(key("d")));
    assert_eq!(resolve(Anchor::BeforeKey, 0).await, Ok(key("a")));
    assert_eq!(resolve(Anchor::BeforeKey, -5).await, Ok(Bytes::new()));
    assert_eq!(
        resolve(Anchor::AfterKey, 9).await,
        Ok(Bytes::from_static(b"\xff"))
    );
    transaction.commit().await.unwrap();
    assert_eq!(
        keys(&database.transaction(), "", "z", Direction::Forward).await,
        ["a", "b", "bb", "d"].map(key)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_transactions_are_serializable() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    join_all((0..8).map(|_| async {
        for _ in 0..20 {
            let transaction = database.transaction();
            let mut outcome = increment(&transaction).await;
            while let Err(error) = outcome {
                transaction.on_error(error).await.unwrap();
                outcome = increment(&transaction).await;
            }
        }
    }))
    .await;
    assert_eq!(
        get(&database.transaction(), "n").await,
        Ok(Some(key("160")))
    );
}

async fn increment(transaction: &Transaction) -> Result<(), ErrorCode> {
    let current = get(transaction, "n").await?.map_or(0, |value| {
        std::str::from_utf8(&value).unwrap().parse::<u32>().unwrap()
    });
    set(transaction, "n", &(current + 1).to_string());
    transaction.commit().await
}

#[tokio::test(flavor = "multi_thread")]
async fn only_serializable_reads_conflict() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    for (isolation, expected) in [
        (Isolation::Serializable, Err(ErrorCode::NOT_COMMITTED)),
        (Isolation::Snapshot, Ok(())),
    ] {
        let (reader, writer) = (database.transaction(), database.transaction());
        reader.attempt().get(key("x"), isolation).await.unwrap();
        set(&writer, "x", "1");
        writer.commit().await.unwrap();
        set(&reader, "y", "1");
        assert_eq!(reader.commit().await, expected);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn retry_limits_and_timeouts_end_a_transaction_until_reset() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    let error = ErrorCode::TRANSACTION_TOO_OLD;
    let transaction = database.transaction();
    transaction
        .attempt()
        .configure(Ok(Setting::RetryLimit(RetryLimit::AtMost(1))));
    assert_eq!(transaction.on_error(error).await, Ok(()));
    assert_eq!(transaction.on_error(error).await, Err(error));
    assert_eq!(
        transaction.on_error(error).await,
        Err(ErrorCode::TRANSACTION_CANCELLED)
    );
    transaction.reset();
    assert_eq!(transaction.on_error(error).await, Ok(()));

    transaction
        .attempt()
        .configure(Ok(Setting::Timeout(Some(Duration::from_millis(1)))));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        get(&transaction, "x").await,
        Err(ErrorCode::TRANSACTION_TIMED_OUT)
    );
    assert_eq!(
        transaction.on_error(error).await,
        Err(ErrorCode::TRANSACTION_TIMED_OUT)
    );
    transaction.reset();
    assert_eq!(get(&transaction, "x").await, Ok(None));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_retry_cancels_or_resets_the_transaction() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    let fatal = ErrorCode::KEY_TOO_LARGE;
    let transaction = database.transaction();
    assert_eq!(transaction.on_error(fatal).await, Err(fatal));
    assert_eq!(
        get(&transaction, "x").await,
        Err(ErrorCode::TRANSACTION_CANCELLED)
    );
    transaction.reset();
    assert_eq!(get(&transaction, "x").await, Ok(None));
    assert_eq!(
        transaction.on_error(ErrorCode::SUCCESS).await,
        Err(ErrorCode::CLIENT_INVALID_OPERATION)
    );

    let transaction = cluster.database_at(ApiVersion(600)).transaction();
    set(&transaction, "x", "discarded");
    assert_eq!(transaction.on_error(fatal).await, Err(fatal));
    assert_eq!(get(&transaction, "x").await, Ok(None));
}

#[tokio::test(flavor = "multi_thread")]
async fn invalid_writes_surface_when_committing() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    let attempt = |name: Bytes, value: usize, limit| {
        let transaction = database.transaction();
        transaction
            .attempt()
            .configure(SizeLimit::try_from(limit).map(Setting::SizeLimit));
        transaction.attempt().write(Ok(Write::Set {
            key: name,
            value: vec![0; value].into(),
        }));
        async move { transaction.commit().await }
    };
    let cases = [
        (
            Bytes::from_static(b"\xff\x02"),
            1,
            1_000,
            ErrorCode::KEY_OUTSIDE_LEGAL_RANGE,
        ),
        (
            vec![b'k'; 10_001].into(),
            1,
            1_000_000,
            ErrorCode::KEY_TOO_LARGE,
        ),
        (key("k"), 100_001, 1_000_000, ErrorCode::VALUE_TOO_LARGE),
        (key("k"), 100, 32, ErrorCode::TRANSACTION_TOO_LARGE),
        (key("k"), 1, 31, ErrorCode::INVALID_OPTION_VALUE),
        (key("k"), 1, 10_000_001, ErrorCode::INVALID_OPTION_VALUE),
    ];
    for (name, value, limit, expected) in cases {
        assert_eq!(attempt(name, value, limit).await, Err(expected));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn versionstamped_keys_are_unreadable_until_committed() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    let transaction = database.transaction();
    let encoded = Bytes::from([b"s".as_slice(), &[0; 10], &1i32.to_le_bytes()].concat());
    let stamped = |transaction: &Transaction| {
        transaction.attempt().write(Ok(Write::StampedKey {
            key: StampTemplate::parse(&encoded, OffsetWidth::FourBytes).unwrap(),
            value: key("v"),
        }));
    };
    stamped(&transaction);
    let blocked = transaction.attempt().get_range(scan(
        first_at_or_after("a"),
        first_at_or_after("z"),
        Direction::Forward,
    ));
    assert_eq!(blocked.await, Err(ErrorCode::ACCESSED_UNREADABLE));
    assert_eq!(
        transaction.commit().await,
        Err(ErrorCode::ACCESSED_UNREADABLE)
    );
    transaction.reset();
    stamped(&transaction);
    let stamp = transaction.attempt().versionstamp();
    transaction.commit().await.unwrap();
    let expected = Bytes::from([b"s".as_slice(), &stamp.await.unwrap().to_bytes()].concat());
    assert_eq!(
        keys(&database.transaction(), "a", "z", Direction::Forward).await,
        [expected]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn watches_arm_on_commit_and_fail_on_reset() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    let transaction = database.transaction();
    let abandoned = transaction.attempt().watch(key("w"));
    transaction.reset();
    assert_eq!(abandoned.await, Err(ErrorCode::TRANSACTION_CANCELLED));

    let mut watch = tokio::spawn(transaction.attempt().watch(key("w")));
    transaction.commit().await.unwrap();
    drop(transaction);
    assert!(
        timeout(Duration::from_millis(100), &mut watch)
            .await
            .is_err()
    );
    let writer = database.transaction();
    set(&writer, "w", "1");
    writer.commit().await.unwrap();
    assert_eq!(
        timeout(Duration::from_secs(5), watch)
            .await
            .unwrap()
            .unwrap(),
        Ok(())
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn clients_survive_a_server_restart() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    let transaction = database.transaction();
    set(&transaction, "kept", "1");
    transaction.commit().await.unwrap();
    cluster.server.abort();
    let _ = cluster.server.await;
    let reader = database.transaction();
    let pending = reader.attempt().get(key("kept"), Isolation::Serializable);
    let pending = tokio::spawn(pending);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let listener = TcpListener::bind(cluster.address).await.unwrap();
    let _server = launch(listener, cluster.directory.path());
    let value = timeout(Duration::from_secs(5), pending).await;
    assert_eq!(value.unwrap().unwrap(), Ok(Some(key("1"))));
}

fn edit_tenant(database: &Database, edit: impl FnOnce(Bytes) -> Write, name: &str) -> Transaction {
    let transaction = database.transaction();
    transaction
        .attempt()
        .configure(Ok(Setting::SpecialWritesEnabled));
    let record = [b"\xff\xff/management/tenant/map/", name.as_bytes()].concat();
    transaction.attempt().write(Ok(edit(record.into())));
    transaction
}

fn create(key: Bytes) -> Write {
    let value = Bytes::new();
    Write::Set { key, value }
}

fn delete(key: Bytes) -> Write {
    Write::Clear(key)
}

#[tokio::test(flavor = "multi_thread")]
async fn tenants_isolate_their_keys() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    for name in ["one", "two"] {
        let creation = edit_tenant(&database, create, name);
        creation.commit().await.unwrap();
        let writer = database.tenant_transaction(tenant(name));
        set(&writer, "k", name);
        writer.commit().await.unwrap();
    }
    for name in ["one", "two"] {
        let reader = database.tenant_transaction(tenant(name));
        assert_eq!(get(&reader, "k").await, Ok(Some(key(name))));
        assert_eq!(keys(&reader, "", "z", Direction::Reverse).await, [key("k")]);
        let past_the_end = KeySelector {
            key: key("k"),
            anchor: Anchor::AfterKey,
            offset: 5,
        };
        let resolved = reader
            .attempt()
            .get_key(past_the_end, Isolation::Serializable);
        assert_eq!(resolved.await, Ok(Bytes::from_static(b"\xff")));
    }
    let missing = database.tenant_transaction(tenant("three"));
    assert_eq!(get(&missing, "k").await, Err(ErrorCode::TENANT_NOT_FOUND));
    let refused = edit_tenant(&database, delete, "one").commit().await;
    assert_eq!(refused, Err(ErrorCode::TENANT_NOT_EMPTY));
}

#[tokio::test(flavor = "multi_thread")]
async fn deleting_a_tenant_conflicts_with_writes_into_it() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    edit_tenant(&database, create, "t").commit().await.unwrap();
    let writer = database.tenant_transaction(tenant("t"));
    assert_eq!(get(&writer, "k").await, Ok(None));
    set(&writer, "k", "v");
    let deletion = edit_tenant(&database, delete, "t");
    deletion.attempt().read_version().await.unwrap();
    deletion.commit().await.unwrap();
    assert_eq!(writer.commit().await, Err(ErrorCode::NOT_COMMITTED));
}

async fn read_special(transaction: &Transaction, name: &[u8]) -> String {
    let value = transaction
        .attempt()
        .get(Bytes::copy_from_slice(name), Isolation::Serializable)
        .await;
    String::from_utf8(value.unwrap().unwrap().to_vec()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reboot_recovers_data_and_advances_the_generation() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    let transaction = database.transaction();
    set(&transaction, "kept", "1");
    transaction.commit().await.unwrap();
    let status = b"\xff\xff/status/json";
    let before = read_special(&database.transaction(), status).await;
    assert!(before.contains(r#""generation":1,"#), "{before}");
    timeout(Duration::from_secs(5), database.reboot())
        .await
        .unwrap()
        .unwrap();
    let after = read_special(&database.transaction(), status).await;
    assert!(after.contains(r#""generation":2,"#), "{after}");
    assert_eq!(
        get(&database.transaction(), "kept").await,
        Ok(Some(key("1")))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn mapped_ranges_follow_index_entries_and_conflict_on_records() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    let pack = |parts: &[&str]| {
        Bytes::from(
            parts
                .iter()
                .flat_map(|part| [b"\x02", part.as_bytes(), b"\0"].concat())
                .collect::<Vec<u8>>(),
        )
    };
    let write = |transaction: &Transaction, parts: &[&str], value: &str| {
        transaction.attempt().write(Ok(Write::Set {
            key: pack(parts),
            value: key(value),
        }));
    };
    let setup = database.transaction();
    write(&setup, &["index", "red", "7"], "");
    write(&setup, &["record", "7", "a"], "1");
    write(&setup, &["record", "7", "b"], "2");
    write(&setup, &["record", "8", "a"], "3");
    setup.commit().await.unwrap();

    let reader = database.transaction();
    let mapper = pack(&["record", "{K[2]}", "{...}"]);
    let request = scan(
        KeySelector::first_at_or_after(pack(&["index"])),
        KeySelector::first_at_or_after(pack(&["indey"])),
        Direction::Forward,
    );
    let modified = database.transaction();
    write(&modified, &["record", "7", "a"], "own");
    assert_eq!(
        modified
            .attempt()
            .get_mapped_range(request.clone(), mapper.clone())
            .await,
        Err(ErrorCode::MAPPED_RANGE_READS_OWN_WRITES)
    );
    let page = reader.attempt().get_mapped_range(request, mapper);
    let rows = page.await.unwrap().rows;
    assert_eq!(rows.len(), 1);
    let found: Vec<_> = rows[0].found.iter().map(|row| row.value.clone()).collect();
    assert_eq!(found, ["1", "2"].map(key));

    let writer = database.transaction();
    write(&writer, &["record", "7", "c"], "4");
    writer.commit().await.unwrap();
    set(&reader, "x", "1");
    assert_eq!(reader.commit().await, Err(ErrorCode::NOT_COMMITTED));
}

#[tokio::test(flavor = "multi_thread")]
async fn using_a_transaction_after_its_commit_poisons_it() {
    let cluster = Cluster::start().await;
    let transaction = cluster.database().transaction();
    set(&transaction, "x", "1");
    transaction.commit().await.unwrap();
    assert!(transaction.committed_version().0 > 0);
    assert_eq!(
        get(&transaction, "x").await,
        Err(ErrorCode::USED_DURING_COMMIT)
    );
    assert_eq!(
        transaction.on_error(ErrorCode::NOT_COMMITTED).await,
        Err(ErrorCode::USED_DURING_COMMIT)
    );
    transaction.reset();
    assert_eq!(get(&transaction, "x").await, Ok(Some(key("1"))));

    let restarting = cluster.database_at(ApiVersion(400)).transaction();
    set(&restarting, "x", "2");
    restarting.commit().await.unwrap();
    assert_eq!(get(&restarting, "x").await, Ok(Some(key("2"))));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_read_fails_the_commit() {
    let cluster = Cluster::start().await;
    let transaction = cluster.database().transaction();
    transaction
        .attempt()
        .set_read_version(crustacean_core::version::Version(i64::MAX));
    let failed = get(&transaction, "x").await;
    assert!(failed.is_err());
    set(&transaction, "x", "1");
    assert_eq!(transaction.commit().await, failed.map(|_| ()));
}

#[tokio::test(flavor = "multi_thread")]
async fn conflicting_keys_are_reported_after_a_failed_commit() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    let reader = database.transaction();
    reader.attempt().configure(Ok(Setting::ConflictReportsKept));
    get(&reader, "a").await.unwrap();
    get(&reader, "c").await.unwrap();
    let writer = database.transaction();
    set(&writer, "a", "1");
    writer.commit().await.unwrap();
    set(&reader, "b", "1");
    assert_eq!(reader.commit().await, Err(ErrorCode::NOT_COMMITTED));
    reader.on_error(ErrorCode::NOT_COMMITTED).await.unwrap();
    let module = b"\xff\xff/transaction/conflicting_keys/";
    let within =
        |suffix: &[u8]| KeySelector::first_at_or_after([module.as_slice(), suffix].concat().into());
    let page = reader
        .attempt()
        .get_range(scan(within(b""), within(b"\xff"), Direction::Forward))
        .await
        .unwrap();
    let rows: Vec<_> = page
        .rows
        .iter()
        .map(|row| (row.key.slice(module.len()..), row.value.clone()))
        .collect();
    assert_eq!(rows, [(key("a"), key("1")), (key("a\0"), key("0"))]);
}

#[tokio::test(flavor = "multi_thread")]
async fn sizes_count_writes_and_dependencies() {
    let cluster = Cluster::start().await;
    let transaction = cluster.database().transaction();
    let size = || transaction.attempt().approximate_size().unwrap();
    set(&transaction, "abc", "12345");
    assert_eq!(size(), 83);
    get(&transaction, "abc").await.unwrap();
    assert_eq!(size(), 83);
    get(&transaction, "abd").await.unwrap();
    assert_eq!(size(), 114);
    transaction.attempt().add_conflict(
        ConflictKind::Write,
        &KeyRange::new(key("abc"), key("abcdef")).unwrap(),
    );
    assert_eq!(size(), 147);
}

#[tokio::test(flavor = "multi_thread")]
async fn tenant_transactions_cannot_reach_system_keys() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    edit_tenant(&database, create, "t").commit().await.unwrap();
    let transaction = database.tenant_transaction(tenant("t"));
    transaction
        .attempt()
        .configure(Ok(Setting::SystemKeys(SystemKeys::Readable)));
    assert_eq!(get(&transaction, "x").await, Err(ErrorCode::INVALID_OPTION));
}

#[tokio::test(flavor = "multi_thread")]
async fn ranges_known_from_own_writes_need_no_tenant() {
    let cluster = Cluster::start().await;
    let transaction = cluster.database().tenant_transaction(tenant("missing"));
    transaction.attempt().write(Ok(Write::ClearRange(
        KeyRange::new(key("a"), key("m")).unwrap(),
    )));
    set(&transaction, "b", "1");
    let within = |begin, end, rows| PageRequest {
        limits: Limits { rows, ..EVERYTHING },
        ..scan(
            first_at_or_after(begin),
            first_at_or_after(end),
            Direction::Forward,
        )
    };
    let known = transaction.attempt().get_range(within("a", "m", 10)).await;
    assert_eq!(known.unwrap().rows.len(), 1);
    let satisfied = transaction.attempt().get_range(within("a", "z", 1)).await;
    assert_eq!(satisfied.unwrap().rows.len(), 1);
    let unknown = transaction.attempt().get_range(within("a", "z", 2)).await;
    assert_eq!(unknown, Err(ErrorCode::TENANT_NOT_FOUND));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timeout_spans_retries_after_future_versions() {
    let cluster = Cluster::start().await;
    let transaction = cluster.database().transaction();
    let read_the_future = async || {
        transaction
            .attempt()
            .configure(Ok(Setting::Timeout(Some(Duration::from_millis(1_500)))));
        transaction
            .attempt()
            .set_read_version(crustacean_core::version::Version(i64::MAX));
        get(&transaction, "x").await
    };
    assert_eq!(read_the_future().await, Err(ErrorCode::FUTURE_VERSION));
    transaction
        .on_error(ErrorCode::FUTURE_VERSION)
        .await
        .unwrap();
    assert_eq!(
        read_the_future().await,
        Err(ErrorCode::TRANSACTION_TIMED_OUT)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn size_estimates_leave_the_read_version_open() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    let version = database.read_version().await.unwrap();
    let transaction = database.transaction();
    let range = KeyRange::new(key("a"), key("z")).unwrap();
    let attempt = transaction.attempt();
    attempt.estimated_size(range.clone()).await.unwrap();
    attempt.split_points(range, 100).await.unwrap();
    attempt.set_read_version(version);
    assert_eq!(attempt.read_version().await, Ok(version));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_range_cut_short_by_its_limit_ignores_changes_past_its_last_row() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    let setup = database.transaction();
    ["a", "b", "c", "d", "e"]
        .iter()
        .for_each(|name| set(&setup, name, "v"));
    setup.commit().await.unwrap();
    let cases = [
        (Direction::Forward, "d", Ok(())),
        (Direction::Forward, "b", Err(ErrorCode::NOT_COMMITTED)),
        (Direction::Reverse, "b", Ok(())),
        (Direction::Reverse, "d", Err(ErrorCode::NOT_COMMITTED)),
    ];
    for (direction, disturbed, expected) in cases {
        let reader = database.transaction();
        let request = PageRequest {
            limits: Limits {
                rows: 2,
                bytes: usize::MAX,
            },
            ..scan(
                first_at_or_after("a"),
                KeySelector {
                    offset: 2,
                    ..first_at_or_after("e")
                },
                direction,
            )
        };
        let page = reader.attempt().get_range(request).await.unwrap();
        assert_eq!(page.rows.len(), 2);
        let writer = database.transaction();
        set(&writer, disturbed, "changed");
        writer.commit().await.unwrap();
        set(&reader, "result", "x");
        assert_eq!(reader.commit().await.map(|_| ()), expected);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_range_known_to_be_empty_needs_no_database() {
    let cluster = Cluster::start().await;
    let database = cluster.database();
    let version = database.read_version().await.unwrap();
    let transaction = database.transaction();
    let attempt = transaction.attempt();
    attempt.write(Ok(Write::ClearRange(
        KeyRange::new(key("a"), key("m")).unwrap(),
    )));
    let back = |name, offset| KeySelector {
        offset,
        ..first_at_or_after(name)
    };
    let request = scan(back("c", -5), back("d", -7), Direction::Forward);
    let page = attempt.get_range(request).await.unwrap();
    assert!(page.rows.is_empty());
    attempt.set_read_version(version);
    assert_eq!(attempt.read_version().await, Ok(version));
}
