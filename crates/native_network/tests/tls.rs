#[path = "../../tls/tests/forge/mod.rs"]
mod forge;

use std::{fs, path::PathBuf, time::Duration};

use bytes::Bytes;
use crustacean_core::{
    address::{Address, Contact, NOWHERE},
    error::ErrorCode,
};
use crustacean_knobs::book::Knobs;
use crustacean_native_network::{
    service::{Inbox, Place, Remote},
    station::{Native, NativeNetwork},
};
use crustacean_reactor::{
    journal::Silence,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority, tasks::TaskId};
use crustacean_tls::settings::{Settings, Source};
use crustacean_transport::{
    entrance::Entrance,
    station::{Role, Station},
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::{PingRequest, Void},
        coordination::{GetLeaderRequest, LeaderInfo, Nomination},
    },
    uid::Uid,
};
use futures::future::{Either, select};

use crate::forge::Forge;

fn certificate(name: &str) -> PathBuf {
    thread_local! {
        static FORGE: Forge = Forge::default();
    }
    FORGE.with(|forge| forge.path(name))
}

fn settings(certificate: PathBuf, key: PathBuf, authorities: PathBuf) -> Settings {
    Settings {
        certificate: Source::File(certificate),
        key: Source::File(key),
        authorities: Source::File(authorities),
        ..Settings::default()
    }
}

fn known(name: &str, authority: &str) -> Settings {
    let (own, key) = (format!("{name}.pem"), format!("{name}.key"));
    let own = match name {
        "server" => "chain.pem".to_owned(),
        _ => own,
    };
    settings(certificate(&own), certificate(&key), certificate(authority))
}

fn anonymous() -> Settings {
    Settings {
        authorities: Source::File(certificate("root.pem")),
        ..Settings::default()
    }
}

fn reactor() -> Reactor {
    Reactor::new(Pace::default(), Silence).unwrap()
}

fn free(ending: &str) -> Address {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    format!("127.0.0.1:{port}{ending}").parse().unwrap()
}

fn server(reactor: &Reactor, own: Contact, settings: Settings) -> NativeNetwork {
    let network = Native::open(
        reactor.clone(),
        Role::Server,
        own,
        &Knobs::default(),
        settings,
    );
    [Some(own.primary), own.secondary]
        .into_iter()
        .flatten()
        .for_each(|address| {
            TaskId::spawn(Entrance(network.clone()).listen(address), |_| {});
        });
    network
}

fn sealed(reactor: &Reactor, settings: Settings) -> NativeNetwork {
    let own = Contact {
        primary: free(":tls"),
        secondary: None,
    };
    server(reactor, own, settings)
}

fn client(reactor: &Reactor, settings: Settings) -> NativeNetwork {
    Native::open(
        reactor.clone(),
        Role::Client,
        NOWHERE,
        &Knobs::default(),
        settings,
    )
}

fn leader(information: Bytes) -> LeaderInfo {
    LeaderInfo {
        change_id: Uid::default(),
        serialized_info: information,
        forward: Flag::Off,
    }
}

struct Doors {
    public: Place,
    private: Place,
}

fn serve(network: &NativeNetwork) -> Doors {
    let echo: Inbox<GetLeaderRequest> = Inbox::open(network, Priority::DEFAULT_ENDPOINT);
    let pings: Inbox<PingRequest> = Inbox::open(network, Priority::DEFAULT_ENDPOINT);
    let contact = network.station().contact();
    let place = |token| Place { contact, token };
    let doors = Doors {
        public: place(echo.token()),
        private: place(pings.token()),
    };
    let echoing = async move {
        loop {
            let asked = echo.next().await?;
            let leader = Some(leader(asked.request.key));
            asked.caller.answer(Ok(Nomination { leader }));
        }
    };
    let answering = async move {
        loop {
            pings.next().await?.caller.answer(Ok(Void {}));
        }
    };
    TaskId::spawn(echoing, |_: Result<(), Fault>| {});
    TaskId::spawn(answering, |_: Result<(), Fault>| {});
    doors
}

async fn echoed(network: &NativeNetwork, place: Place, text: Bytes) -> Result<Bytes, Fault> {
    let remote: Remote<GetLeaderRequest> = Remote::at(network, place);
    let request = |reply| GetLeaderRequest {
        key: text,
        known_leader: Uid::default(),
        reply,
    };
    let nomination = remote.ask(request).await?;
    Ok(nomination
        .leader
        .map(|it| it.serialized_info)
        .unwrap_or_default())
}

async fn pinged(network: &NativeNetwork, place: Place) -> Result<(), Fault> {
    let remote: Remote<PingRequest> = Remote::at(network, place);
    remote.ask(|reply| PingRequest { reply }).await.map(drop)
}

async fn within<T>(
    network: &NativeNetwork,
    seconds: f64,
    work: impl Future<Output = Result<T, Fault>>,
) -> Option<Result<T, Fault>> {
    let expiry = network.station().pause(seconds, Priority::DEFAULT_DELAY);
    match select(Box::pin(work), expiry).await {
        Either::Left((outcome, _)) => Some(outcome),
        Either::Right(_) => None,
    }
}

const GREETING: Bytes = Bytes::from_static(b"greeting");

#[test]
fn messages_of_all_sizes_travel_under_a_seal() {
    let reactor = reactor();
    let server = sealed(&reactor, known("server", "root.pem"));
    let client = client(&reactor, known("client", "root.pem"));
    let doors = serve(&server);
    let asking = async move {
        let sizes = [1, 100, 5_000, 16_384, 16_385, 70_000, 300_000, 3_000_000];
        let texts = sizes.map(|size| Bytes::from_iter((0..size).map(|place| (place % 251) as u8)));
        let answers = texts
            .iter()
            .map(|text| echoed(&client, doors.public, text.clone()));
        let answers = futures::future::try_join_all(answers).await?;
        assert!(answers == texts);
        pinged(&client, doors.private).await
    };
    reactor.block_on(asking).unwrap().unwrap();
}

#[test]
fn a_visitor_without_a_certificate_reaches_public_doors_only() {
    let reactor = reactor();
    let server = sealed(&reactor, known("server", "root.pem"));
    let client = client(&reactor, anonymous());
    let doors = serve(&server);
    let asking = async move {
        assert_eq!(echoed(&client, doors.public, GREETING).await, Ok(GREETING));
        Ok(pinged(&client, doors.private).await)
    };
    let refused = reactor.block_on(asking).unwrap().unwrap();
    let code = refused.map_err(|fault| fault.code);
    assert_eq!(code, Err(ErrorCode::UNAUTHORIZED_ATTEMPT));
}

#[test]
fn strangers_do_not_get_in() {
    [
        ("server", known("foreign", "root.pem")),
        ("server", known("client", "stranger.pem")),
        ("foreign", known("client", "root.pem")),
        ("server", Settings::default()),
    ]
    .into_iter()
    .for_each(|(name, stranger)| {
        let reactor = reactor();
        let server = sealed(&reactor, known(name, "root.pem"));
        let client = client(&reactor, stranger);
        let doors = serve(&server);
        let asking = async move {
            let answer = within(&client, 3.0, echoed(&client, doors.public, GREETING)).await;
            Ok(answer.and_then(Result::ok))
        };
        let answer = reactor.block_on(asking).unwrap().unwrap();
        assert_eq!(answer, None, "{name}");
        let refusals = server.station().tls_refusals();
        assert!(refusals <= 3, "{refusals} attempts in three seconds");
    });
}

#[test]
fn a_server_with_two_addresses_serves_plain_and_sealed_visitors() {
    [["", ":tls"], [":tls", ""]]
        .into_iter()
        .for_each(|endings| {
            let [primary, second] = endings.map(free);
            let own = Contact {
                primary,
                secondary: Some(second),
            };
            let reactor = reactor();
            let server = server(&reactor, own, known("server", "root.pem"));
            let plain = client(&reactor, Settings::default());
            let sealed = client(&reactor, known("client", "root.pem"));
            let door = serve(&server).public;
            let asking = async move {
                let answers = [primary, second].map(|address| {
                    let visitor = match address.is_encrypted() {
                        true => &sealed,
                        false => &plain,
                    };
                    let alone = Contact {
                        primary: address,
                        secondary: None,
                    };
                    let contact = door.contact.facing(&alone);
                    echoed(visitor, Place { contact, ..door }, GREETING)
                });
                futures::future::try_join_all(answers).await
            };
            let answers = reactor.block_on(asking).unwrap().unwrap();
            assert_eq!(answers, [GREETING, GREETING]);
        });
}

#[test]
fn changed_files_are_read_again() {
    let folder = std::env::temp_dir().join(format!("crustacean-tls-{}", std::process::id()));
    fs::create_dir_all(&folder).unwrap();
    let files = folder.clone();
    let place = move |name: &str, source: &str| {
        let path = files.join(name);
        fs::copy(certificate(source), &path).unwrap();
        path
    };
    let own = place("own.pem", "foreign.pem");
    let key = place("own.key", "foreign.key");
    let changing = Settings {
        refresh: Duration::from_millis(500),
        ..settings(own, key, certificate("root.pem"))
    };
    let reactor = reactor();
    let server = sealed(&reactor, changing);
    let client = client(&reactor, known("client", "root.pem"));
    let doors = serve(&server);
    let asking = async move {
        let early = within(&client, 1.0, echoed(&client, doors.public, GREETING)).await;
        assert_eq!(early.and_then(Result::ok), None);
        place("own.pem", "chain.pem");
        place("own.key", "server.key");
        let mut answer = None;
        while answer.is_none() {
            let asked = echoed(&client, doors.public, GREETING);
            answer = within(&client, 30.0, asked).await.and_then(Result::ok);
        }
        Ok(answer)
    };
    assert_eq!(reactor.block_on(asking).unwrap(), Ok(Some(GREETING)));
    fs::remove_dir_all(&folder).unwrap();
}
