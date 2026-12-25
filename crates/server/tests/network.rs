use std::time::Duration;

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    mutation::{Mutation, Operation},
    protocol::{
        CommitRequest, Continuation, Direction, Envelope, Query, RangeQuery, Request, Response,
    },
    version::Version,
};
use crustacean_server::service::serve;
use futures::{SinkExt, StreamExt, future::join_all};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_util::codec::{Framed, LengthDelimitedCodec};

struct Client(Framed<TcpStream, LengthDelimitedCodec>);

impl Client {
    async fn send(&mut self, id: u64, body: Request) {
        let frame = Envelope { id, body }.encode().unwrap();
        self.0.send(frame).await.unwrap();
    }

    async fn receive(&mut self) -> Envelope<Response> {
        Envelope::decode(&self.0.next().await.unwrap().unwrap()).unwrap()
    }

    async fn call(&mut self, body: Request) -> Response {
        self.send(0, body).await;
        self.receive().await.body
    }

    async fn read_version(&mut self) -> Version {
        match self.call(Request::ReadVersion).await {
            Response::ReadVersion(version) => version,
            other => panic!("unexpected {other:?}"),
        }
    }

    async fn get(&mut self, key: &'static str) -> Option<Bytes> {
        let version = self.read_version().await;
        let query = Query::Get(Bytes::from(key));
        match self.call(Request::Read { version, query }).await {
            Response::Value(value) => value,
            other => panic!("unexpected {other:?}"),
        }
    }
}

struct Server {
    address: std::net::SocketAddr,
    _directory: tempfile::TempDir,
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
        let stream = TcpStream::connect(self.address).await.unwrap();
        Client(Framed::new(stream, LengthDelimitedCodec::new()))
    }
}

fn write(read_version: Version, key: String, value: Bytes) -> Request {
    let key = Bytes::from(key);
    Request::Commit(CommitRequest {
        read_version,
        reads: vec![KeyRange::single(key.clone())],
        writes: vec![KeyRange::single(key.clone())],
        operations: vec![Operation::Plain(Mutation::Set { key, value })],
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_increments_are_never_lost() {
    let server = Server::start().await;
    join_all((0..8).map(|_| async {
        let mut client = server.connect().await;
        let mut committed = 0;
        while committed < 25 {
            let version = client.read_version().await;
            let query = Query::Get(Bytes::from("counter"));
            let current = match client.call(Request::Read { version, query }).await {
                Response::Value(value) => value.map_or(0, |value| {
                    u64::from_le_bytes(value.as_ref().try_into().unwrap())
                }),
                other => panic!("unexpected {other:?}"),
            };
            let next = Bytes::copy_from_slice(&(current + 1).to_le_bytes());
            committed += match client.call(write(version, "counter".into(), next)).await {
                Response::Committed(_) => 1,
                Response::Conflicted(_) => 0,
                other => panic!("unexpected {other:?}"),
            };
        }
    }))
    .await;
    let total = server.connect().await.get("counter").await.unwrap();
    assert_eq!(total.as_ref(), 200u64.to_le_bytes());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_watch_fires_only_when_its_value_changes() {
    let server = Server::start().await;
    let (mut watcher, mut writer) = (server.connect().await, server.connect().await);
    let version = watcher.read_version().await;
    let watch = Request::Watch {
        key: Bytes::from("watched"),
        known: None,
        version,
    };
    watcher.send(7, watch).await;
    writer
        .call(write(version, "other".into(), Bytes::from("x")))
        .await;
    assert!(
        timeout(Duration::from_millis(200), watcher.receive())
            .await
            .is_err()
    );
    writer
        .call(write(version, "watched".into(), Bytes::from("x")))
        .await;
    let fired = timeout(Duration::from_secs(5), watcher.receive())
        .await
        .unwrap();
    assert!(matches!(
        fired,
        Envelope {
            id: 7,
            body: Response::Changed(_)
        }
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn range_reads_respect_direction_and_limits() {
    let server = Server::start().await;
    let mut client = server.connect().await;
    let version = client.read_version().await;
    for index in 0..10 {
        client
            .call(write(version, format!("k{index}"), Bytes::from("v")))
            .await;
    }
    let version = client.read_version().await;
    let query = |direction, row_limit, byte_limit| Request::Read {
        version,
        query: Query::Range(RangeQuery {
            range: KeyRange::new(Bytes::from("k2"), Bytes::from("k8")).unwrap(),
            direction,
            row_limit,
            byte_limit,
        }),
    };
    let cases = [
        (
            query(Direction::Forward, 100, 1_000),
            vec!["k2", "k3", "k4", "k5", "k6", "k7"],
            Continuation::Exhausted,
        ),
        (
            query(Direction::Reverse, 2, 1_000),
            vec!["k7", "k6"],
            Continuation::More,
        ),
        (
            query(Direction::Forward, 100, 40),
            vec!["k2", "k3"],
            Continuation::More,
        ),
    ];
    for (request, expected, expected_continuation) in cases {
        match client.call(request).await {
            Response::Rows { rows, continuation } => {
                assert_eq!(
                    rows.iter().map(|row| row.key.clone()).collect::<Vec<_>>(),
                    expected
                );
                assert_eq!(continuation, expected_continuation);
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    let future = Request::Read {
        version: Version(i64::MAX),
        query: Query::Get(Bytes::from("k1")),
    };
    assert_eq!(
        client.call(future).await,
        Response::Failed(ErrorCode::FUTURE_VERSION)
    );
}
