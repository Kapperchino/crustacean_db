use std::{net::SocketAddr, time::Duration};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    protocol::{Continuation, Row},
    selector::{Anchor, KeySelector},
    tuple,
    version::Version,
};
use crustacean_server::service::serve;
use crustacean_wire::{
    domain::Flag,
    greeting::{Greeting, ProtocolVersion},
    interface::{common::*, coordination::*, proxy::*, storage::*, stream::Acknowledgement},
    packet::{Packet, PacketDecoder, packet},
    peer::{ENDPOINT_NOT_FOUND, PING},
    reply::{ReplyPromise, Request},
    uid::Uid,
};
use futures::StreamExt;
use tokio::{
    io::AsyncWriteExt,
    net::{
        TcpListener, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    time::timeout,
};
use tokio_util::codec::FramedRead;

const LEADER: Uid = Uid::well_known(3);
const OPEN_DATABASE: Uid = Uid::well_known(4);
const LATEST: Version = Version(-2);
const LOCK_AWARE: u32 = 1;

struct Server {
    address: SocketAddr,
    _directory: tempfile::TempDir,
}

struct Client {
    incoming: FramedRead<OwnedReadHalf, PacketDecoder>,
    outgoing: OwnedWriteHalf,
}

struct Session {
    client: Client,
    info: ClientDbInfo,
    storage: Uid,
}

fn watch(version: Version, key: &'static str) -> WatchValueRequest {
    WatchValueRequest {
        key: Bytes::from(key),
        value: None,
        version,
        tags: None,
        debug_id: None,
        reply: reply(),
        span: span(),
        tenant: no_tenant(),
    }
}

fn span() -> SpanContext {
    SpanContext {
        trace: Uid::default(),
        span: 0,
        flags: 0,
    }
}

fn no_tenant() -> TenantInfo {
    TenantInfo {
        id: NO_TENANT,
        token: None,
    }
}

fn no_versions() -> VersionVector {
    VersionVector {
        newest: Version(-1),
    }
}

fn reply<T>() -> ReplyPromise<T> {
    ReplyPromise::to(Uid::random_reply())
}

fn set(key: &'static str, value: &'static str) -> MutationRecord {
    MutationRecord {
        kind: 0,
        first: Bytes::from(key),
        second: Bytes::from(value),
    }
}

fn clear(begin: &'static str, end: &'static str) -> MutationRecord {
    MutationRecord {
        kind: 1,
        ..set(begin, end)
    }
}

fn clear_tenants() -> MutationRecord {
    MutationRecord {
        kind: 1,
        first: Bytes::from_static(b"\xff/tenant/map/"),
        second: Bytes::from_static(b"\xff/tenant/map0"),
    }
}

fn tenant_key(tenant: i64, key: &str) -> Bytes {
    [tenant.to_be_bytes().as_slice(), key.as_bytes()]
        .concat()
        .into()
}

fn row(key: &'static str, value: &'static str) -> Row {
    Row {
        key: Bytes::from(key),
        value: Bytes::from(value),
    }
}

fn open_database(known: Uid) -> OpenDatabaseRequest {
    OpenDatabaseRequest {
        issues: Vec::new(),
        supported_versions: Vec::new(),
        trace_log_group: Bytes::new(),
        known_client_info: known,
        cluster_key: Bytes::from("test:test"),
        coordinators: Vec::new(),
        reply: reply(),
        hostnames: Vec::new(),
        internal: Flag::On,
    }
}

fn commit(
    read: Version,
    key: &'static str,
    mutations: Vec<MutationRecord>,
) -> CommitTransactionRequest {
    let touched = vec![KeyRange::single(Bytes::from(key))];
    CommitTransactionRequest {
        transaction: CommitTransaction {
            read_conflicts: touched.clone(),
            write_conflicts: touched,
            mutations,
            read_snapshot: read,
            report_conflicting_keys: Flag::Off,
            lock_aware: Flag::Off,
            span: None,
            tenants: None,
        },
        reply: reply(),
        flags: 0,
        debug_id: None,
        cost: None,
        tags: None,
        span: span(),
        tenant: no_tenant(),
        idempotency_id: Bytes::new(),
    }
}

impl Server {
    async fn start() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(serve(listener, directory.path().join("log")));
        Self {
            address,
            _directory: directory,
        }
    }

    async fn connect(&self) -> Client {
        let mut stream = TcpStream::connect(self.address).await.unwrap();
        let greeting = Greeting {
            protocol: ProtocolVersion::CURRENT,
            address: stream.local_addr().unwrap(),
            connection: 1,
        };
        stream.write_all(&greeting.encoded()).await.unwrap();
        let remote = Greeting::receive(&mut stream).await.unwrap();
        assert_eq!(remote.protocol, ProtocolVersion::CURRENT);
        assert_eq!(remote.address, self.address);
        let (incoming, outgoing) = stream.into_split();
        Client {
            incoming: FramedRead::new(incoming, PacketDecoder),
            outgoing,
        }
    }

    async fn open(&self) -> Session {
        let mut client = self.connect().await;
        let info = client
            .call(OPEN_DATABASE, open_database(Uid::default()))
            .await
            .unwrap();
        let request = KeyLocationsRequest {
            begin: Bytes::new(),
            end: None,
            limit: 100,
            reverse: Flag::Off,
            reply: reply(),
            span: span(),
            tenant: no_tenant(),
            minimum_tenant_version: LATEST,
        };
        let located = client
            .call(
                info.commit_proxies[0].commit.endpoint.token.adjusted(2),
                request,
            )
            .await
            .unwrap();
        Session {
            client,
            storage: located.shards[0].servers[0].get_value.endpoint.token,
            info,
        }
    }
}

impl Client {
    async fn send<R: Request>(&mut self, to: Uid, request: &R) {
        self.outgoing.write_all(&packet(to, request)).await.unwrap();
    }

    async fn receive(&mut self) -> Packet {
        self.incoming.next().await.unwrap().unwrap()
    }

    async fn call<R: Request>(&mut self, to: Uid, request: R) -> Result<R::Reply, ErrorCode> {
        self.send(to, &request).await;
        let answer = timeout(Duration::from_secs(10), self.receive())
            .await
            .unwrap();
        assert_eq!(answer.token, request.reply().token());
        answer.decode().unwrap()
    }
}

impl Session {
    async fn read_version(&mut self) -> GetReadVersionReply {
        let request = GetReadVersionRequest {
            transaction_count: 1,
            flags: 0,
            tags: Vec::new(),
            debug_id: None,
            reply: reply(),
            span: span(),
            max_version: Version(-1),
        };
        let proxy = self.info.grv_proxies[0].get_read_version.endpoint.token;
        self.client.call(proxy, request).await.unwrap()
    }

    async fn commit(&mut self, request: CommitTransactionRequest) -> Result<CommitId, ErrorCode> {
        let proxy = self.info.commit_proxies[0].commit.endpoint.token;
        self.client.call(proxy, request).await
    }

    async fn write(&mut self, mutations: Vec<MutationRecord>) -> CommitId {
        let version = self.read_version().await.version;
        self.commit(commit(version, "written", mutations))
            .await
            .unwrap()
    }

    async fn create_tenant(&mut self, id: i64) -> TenantInfo {
        let record = MutationRecord {
            first: [b"\xff/tenant/map/".as_slice(), &id.to_be_bytes()]
                .concat()
                .into(),
            ..set("", "entry")
        };
        self.write(vec![record]).await;
        TenantInfo { id, token: None }
    }

    async fn resolve(&mut self, tenant: &TenantInfo, selector: KeySelector) -> KeySelector {
        let request = GetKeyRequest {
            selector,
            version: LATEST,
            tags: None,
            reply: reply(),
            span: span(),
            tenant: tenant.clone(),
            options: None,
            commit_versions: no_versions(),
        };
        let endpoint = self.storage.adjusted(1);
        self.client.call(endpoint, request).await.unwrap().selector
    }

    async fn get(&mut self, key: &'static str, version: Version) -> GetValueReply {
        let request = GetValueRequest {
            key: Bytes::from(key),
            version,
            tags: None,
            reply: reply(),
            span: span(),
            tenant: no_tenant(),
            options: None,
            commit_versions: no_versions(),
        };
        self.client.call(self.storage, request).await.unwrap()
    }

    async fn range(
        &mut self,
        begin: KeySelector,
        end: KeySelector,
        limit: i32,
    ) -> GetKeyValuesReply {
        let request = GetKeyValuesRequest {
            begin,
            end,
            version: LATEST,
            limit,
            byte_limit: 80_000,
            tags: None,
            reply: reply(),
            span: span(),
            tenant: no_tenant(),
            options: None,
            commit_versions: no_versions(),
        };
        let endpoint = self.storage.adjusted(2);
        self.client.call(endpoint, request).await.unwrap()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_finds_the_leader_and_the_database() {
    let server = Server::start().await;
    let mut client = server.connect().await;
    client
        .call(PING, PingRequest { reply: reply() })
        .await
        .unwrap();
    let ask = |known_leader| GetLeaderRequest {
        key: Bytes::from("test:test"),
        known_leader,
        reply: reply(),
    };
    let nomination = client.call(LEADER, ask(Uid::default())).await.unwrap();
    let leader = nomination.leader.unwrap();
    client.send(LEADER, &ask(leader.change_id)).await;
    let info = client
        .call(OPEN_DATABASE, open_database(Uid::default()))
        .await
        .unwrap();
    client.send(OPEN_DATABASE, &open_database(info.id)).await;
    assert!(
        timeout(Duration::from_millis(200), client.receive())
            .await
            .is_err()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_changed_tenant_mode_reaches_waiting_clients() {
    let server = Server::start().await;
    let (mut watcher, mut writer) = (server.open().await, server.open().await);
    let known = open_database(watcher.info.id);
    let token = known.reply.token();
    watcher.client.send(OPEN_DATABASE, &known).await;
    writer.write(vec![set("\u{0}ignored", "x")]).await;
    let mode = MutationRecord {
        kind: 0,
        first: Bytes::from_static(b"\xff/conf/tenant_mode"),
        second: Bytes::from("2"),
    };
    writer.write(vec![mode]).await;
    let answer = timeout(Duration::from_secs(5), watcher.client.receive())
        .await
        .unwrap();
    assert_eq!(answer.token, token);
    let info = answer
        .decode::<Result<ClientDbInfo, ErrorCode>>()
        .unwrap()
        .unwrap();
    assert_eq!(info.tenant_mode.mode, 2);
    assert_eq!(info.cluster_id, watcher.info.cluster_id);
    assert_ne!(info.cluster_id, Uid::default());
    assert_ne!(info.id, watcher.info.id);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_endpoint_is_reported() {
    let server = Server::start().await;
    let mut client = server.connect().await;
    let stale = Uid::random_stream();
    client.send(stale, &PingRequest { reply: reply() }).await;
    let answer = client.receive().await;
    assert_eq!(answer.token, ENDPOINT_NOT_FOUND);
    assert_eq!(answer.decode::<Uid>().unwrap(), stale);
}

#[tokio::test(flavor = "multi_thread")]
async fn commits_are_read_back_and_conflicts_are_refused() {
    let server = Server::start().await;
    let mut session = server.open().await;
    let before = session.read_version().await.version;
    let first = session
        .commit(commit(before, "a", vec![set("a", "1")]))
        .await
        .unwrap();
    assert_eq!(session.get("a", before).await.value, None);
    assert_eq!(
        session.get("a", first.version).await.value,
        Some(Bytes::from("1"))
    );
    assert_eq!(
        session.get("a", Version(1)).await.error,
        Some(ErrorCode::TRANSACTION_TOO_OLD)
    );
    assert_eq!(
        session
            .commit(commit(before, "a", vec![set("a", "2")]))
            .await,
        Err(ErrorCode::NOT_COMMITTED)
    );
    let mut reporting = commit(before, "a", vec![set("a", "2")]);
    reporting.transaction.report_conflicting_keys = Flag::On;
    assert_eq!(
        session.commit(reporting).await.unwrap().conflicting_ranges,
        Some(vec![0])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn ranges_stop_at_their_limits_and_at_the_ends_of_the_database() {
    let server = Server::start().await;
    let mut session = server.open().await;
    session
        .write(vec![set("a", "1"), set("b", "2"), set("c", "3")])
        .await;
    let at = |key: &'static str| KeySelector::first_at_or_after(Bytes::from(key));
    let page = session.range(at("a"), at("d"), 2).await;
    assert_eq!(page.rows.0, [row("a", "1"), row("b", "2")]);
    assert_eq!(page.more, Continuation::More);
    let page = session.range(at("a"), at("d"), -2).await;
    assert_eq!(page.rows.0, [row("c", "3"), row("b", "2")]);
    let page = session.range(at("b"), at("d"), 10).await;
    assert_eq!(page.rows.0, [row("b", "2"), row("c", "3")]);
    assert_eq!(page.more, Continuation::Exhausted);
    let before_everything = KeySelector {
        offset: -5,
        ..at("a")
    };
    let page = session.range(before_everything, at("d"), 10).await;
    assert_eq!(page.error, Some(ErrorCode::WRONG_SHARD_SERVER));
}

#[tokio::test(flavor = "multi_thread")]
async fn selectors_past_either_end_name_the_end_and_the_distance() {
    let server = Server::start().await;
    let mut session = server.open().await;
    let tenant = session.create_tenant(7).await;
    let pairs = ["a", "b", "c"].map(|key| MutationRecord {
        first: tenant_key(tenant.id, key),
        ..set("", "x")
    });
    session.write(pairs.to_vec()).await;
    let select = |key: &'static str, offset| KeySelector {
        offset,
        ..KeySelector::first_at_or_after(Bytes::from(key))
    };
    let found = |key: &'static str| KeySelector {
        key: Bytes::from(key),
        anchor: Anchor::AfterKey,
        offset: 0,
    };
    assert_eq!(session.resolve(&tenant, select("b", 1)).await, found("b"));
    assert_eq!(session.resolve(&tenant, select("b", 0)).await, found("a"));
    assert_eq!(
        session.resolve(&tenant, select("b", -2)).await,
        select("", -1)
    );
    assert_eq!(
        session.resolve(&tenant, select("b", 5)).await,
        KeySelector {
            key: Bytes::from_static(b"\xff\xff"),
            ..select("", 3)
        }
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_pauses_until_its_parts_are_acknowledged() {
    const ROWS: usize = 400;
    const VALUE: usize = 10_000;
    let server = Server::start().await;
    let mut session = server.open().await;
    let value = Bytes::from(vec![b'v'; VALUE]);
    let rows: Vec<_> = (0..ROWS)
        .map(|index| Row {
            key: Bytes::from(format!("row{index:04}")),
            value: value.clone(),
        })
        .collect();
    let writes = rows.iter().map(|row| MutationRecord {
        kind: 0,
        first: row.key.clone(),
        second: row.value.clone(),
    });
    session.write(writes.collect()).await;
    let request = KeyValuesStreamRequest {
        begin: KeySelector::first_at_or_after(Bytes::from("row")),
        end: KeySelector::first_at_or_after(Bytes::from("rox")),
        version: LATEST,
        limit: i32::MAX,
        byte_limit: i32::MAX,
        tags: None,
        reply: reply(),
        span: span(),
        tenant: no_tenant(),
        options: None,
        commit_versions: no_versions(),
    };
    let endpoint = packet(session.storage.adjusted(13), &request);
    session.client.outgoing.write_all(&endpoint).await.unwrap();
    let mut received = Vec::new();
    let mut acknowledge = None;
    let mut parts = 0;
    let mut paused = 0;
    let mut open = true;
    while open {
        match timeout(Duration::from_millis(300), session.client.receive()).await {
            Err(_) => {
                paused += 1;
                let bytes = received.iter().map(Row::weight).sum::<usize>() as i64;
                let progress = Ok::<_, ErrorCode>(Acknowledgement { bytes });
                let progress = packet(acknowledge.unwrap(), &progress);
                session.client.outgoing.write_all(&progress).await.unwrap();
            }
            Ok(part) => {
                assert_eq!(part.token, request.reply.token());
                match part.decode::<Result<KeyValuesStreamReply, _>>().unwrap() {
                    Ok(part) => {
                        assert_eq!(part.sequence, parts);
                        parts += 1;
                        acknowledge = acknowledge.or(part.acknowledge);
                        received.extend(part.rows.0);
                    }
                    Err(error) => {
                        assert_eq!(error, ErrorCode::END_OF_STREAM);
                        open = false;
                    }
                }
            }
        }
    }
    assert_eq!(received, rows);
    assert_eq!(paused, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mapped_range_follows_its_index() {
    let server = Server::start().await;
    let mut session = server.open().await;
    let tenant = session.create_tenant(9).await;
    let index = |id: &'static str| [tuple::bytes(b"index"), tuple::bytes(id.as_bytes())].concat();
    let entry = |id: &'static str| [tuple::bytes(b"row"), tuple::bytes(id.as_bytes())].concat();
    let write = |key: Vec<u8>, value: &'static str| MutationRecord {
        first: [tenant.id.to_be_bytes().as_slice(), &key].concat().into(),
        ..set("", value)
    };
    session
        .write(vec![
            write(index("1"), ""),
            write(index("2"), ""),
            write(entry("1"), "one"),
        ])
        .await;
    let range = KeyRange::starting_with(tuple::bytes(b"index"));
    let request = GetMappedKeyValuesRequest {
        begin: KeySelector::first_at_or_after(range.begin().clone()),
        end: KeySelector::first_at_or_after(range.end().clone()),
        mapper: [tuple::bytes(b"row"), tuple::bytes(b"{K[1]}")]
            .concat()
            .into(),
        version: LATEST,
        limit: 10,
        byte_limit: 80_000,
        tags: None,
        reply: reply(),
        span: span(),
        tenant: tenant.clone(),
        options: None,
        commit_versions: no_versions(),
    };
    let endpoint = session.storage.adjusted(14);
    let mapped = session.client.call(endpoint, request).await.unwrap();
    let expected = [("1", Some("one")), ("2", None)].map(|(id, value)| MappedRow {
        row: Row {
            key: index(id).into(),
            value: Bytes::new(),
        },
        mapped: Mapped::Value(MappedValue {
            key: entry(id).into(),
            result: value.map(Bytes::from),
        }),
    });
    assert_eq!(mapped.error, None);
    assert_eq!(mapped.rows, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_tenant_is_refused_everywhere() {
    let server = Server::start().await;
    let mut session = server.open().await;
    let missing = TenantInfo { id: 5, token: None };
    let version = session.read_version().await.version;
    let request = CommitTransactionRequest {
        tenant: missing.clone(),
        ..commit(version, "a", vec![set("a", "1")])
    };
    assert_eq!(
        session.commit(request).await,
        Err(ErrorCode::TENANT_NOT_FOUND)
    );
    let request = GetKeyRequest {
        selector: KeySelector::first_at_or_after(Bytes::new()),
        version,
        tags: None,
        reply: reply(),
        span: span(),
        tenant: missing,
        options: None,
        commit_versions: no_versions(),
    };
    let endpoint = session.storage.adjusted(1);
    let answer = session.client.call(endpoint, request).await.unwrap();
    assert_eq!(answer.error, Some(ErrorCode::TENANT_NOT_FOUND));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_watch_answers_once_its_value_changes() {
    let server = Server::start().await;
    let (mut watcher, mut writer) = (server.open().await, server.open().await);
    let request = watch(watcher.read_version().await.version, "watched");
    watcher
        .client
        .send(watcher.storage.adjusted(10), &request)
        .await;
    writer.write(vec![set("other", "x")]).await;
    assert!(
        timeout(Duration::from_millis(200), watcher.client.receive())
            .await
            .is_err()
    );
    let committed = writer.write(vec![set("watched", "x")]).await;
    let fired = timeout(Duration::from_secs(5), watcher.client.receive())
        .await
        .unwrap()
        .decode::<Result<WatchValueReply, ErrorCode>>()
        .unwrap()
        .unwrap();
    assert!(fired.version >= committed.version);
}

#[tokio::test(flavor = "multi_thread")]
async fn every_watch_in_a_cleared_range_answers() {
    let server = Server::start().await;
    let (mut watcher, mut writer) = (server.open().await, server.open().await);
    writer.write(vec![set("b1", "x"), set("b2", "x")]).await;
    let version = watcher.read_version().await.version;
    let endpoint = watcher.storage.adjusted(10);
    let watches = ["b1", "b1", "b2", "c"].map(|key| WatchValueRequest {
        value: Some(Bytes::from("x")).filter(|_| key != "c"),
        ..watch(version, key)
    });
    for request in &watches {
        watcher.client.send(endpoint, request).await;
    }
    writer.write(vec![clear("b", "c")]).await;
    let mut answered = Vec::new();
    while let Ok(answer) = timeout(Duration::from_millis(500), watcher.client.receive()).await {
        answered.push(answer.token);
    }
    let mut expected: Vec<_> = watches[..3].iter().map(|w| w.reply.token()).collect();
    answered.sort();
    expected.sort();
    assert_eq!(answered, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_watch_ends_with_its_tenant() {
    let server = Server::start().await;
    let (mut watcher, mut writer) = (server.open().await, server.open().await);
    let tenant = writer.create_tenant(11).await;
    let request = WatchValueRequest {
        tenant,
        ..watch(watcher.read_version().await.version, "watched")
    };
    let endpoint = watcher.storage.adjusted(10);
    watcher.client.send(endpoint, &request).await;
    writer.write(vec![clear_tenants()]).await;
    let answer = timeout(Duration::from_secs(5), watcher.client.receive())
        .await
        .unwrap()
        .decode::<Result<WatchValueReply, ErrorCode>>()
        .unwrap();
    assert!(matches!(answer, Err(ErrorCode::TENANT_REMOVED)));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "waits until the server gives up on the watch"]
async fn an_unfired_watch_times_out() {
    let server = Server::start().await;
    let mut session = server.open().await;
    let request = watch(session.read_version().await.version, "watched");
    let endpoint = session.storage.adjusted(10);
    session.client.send(endpoint, &request).await;
    let answer = timeout(Duration::from_secs(40), session.client.receive())
        .await
        .unwrap();
    assert_eq!(answer.token, request.reply.token());
    assert!(matches!(
        answer
            .decode::<Result<WatchValueReply, ErrorCode>>()
            .unwrap(),
        Err(ErrorCode::TIMED_OUT)
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_locked_database_accepts_only_lock_aware_commits() {
    let server = Server::start().await;
    let mut session = server.open().await;
    let lock = MutationRecord {
        kind: 0,
        first: Bytes::from_static(b"\xff/dbLocked"),
        second: Bytes::from("01234567890123456789abcdef"),
    };
    let locked = session.write(vec![lock]).await.version;
    assert_eq!(session.read_version().await.locked, Flag::On);
    assert_eq!(
        session
            .commit(commit(locked, "a", vec![set("a", "1")]))
            .await,
        Err(ErrorCode::DATABASE_LOCKED)
    );
    let aware = CommitTransactionRequest {
        flags: LOCK_AWARE,
        ..commit(locked, "b", vec![set("b", "1")])
    };
    assert!(session.commit(aware).await.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_idempotent_commit_leaves_its_id_until_it_expires() {
    let server = Server::start().await;
    let mut session = server.open().await;
    let version = session.read_version().await.version;
    let id = Bytes::from("0123456789abcdef");
    let committed = session
        .commit(CommitTransactionRequest {
            idempotency_id: id.clone(),
            ..commit(version, "a", vec![set("a", "1")])
        })
        .await
        .unwrap();
    let ids = [
        Bytes::from_static(b"\xff\x02/idmp/"),
        Bytes::from_static(b"\xff\x02/idmp0"),
    ]
    .map(KeySelector::first_at_or_after);
    let [begin, end] = ids.clone();
    let rows = session.range(begin, end, 10).await.rows.0;
    let [record] = rows.as_slice() else {
        panic!("expected one record, found {rows:?}")
    };
    assert_eq!(record.key[8..16], committed.version.0.to_be_bytes());
    assert_eq!(record.value[17..33], id);
    let expiry = ExpireIdempotencyId {
        commit_version: committed.version,
        batch_high_byte: 0,
        tenant: no_tenant(),
    };
    let proxy = session.info.commit_proxies[0].commit.endpoint.token;
    let expiry = packet(proxy.adjusted(10), &expiry);
    session.client.outgoing.write_all(&expiry).await.unwrap();
    let mut remaining = 1;
    while remaining > 0 {
        let [begin, end] = ids.clone();
        remaining = session.range(begin, end, 10).await.rows.0.len();
    }
}
