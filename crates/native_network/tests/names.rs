use std::net::TcpListener;

use crustacean_core::{
    address::{Address, Contact, NOWHERE, Origin},
    error::ErrorCode,
};
use crustacean_knobs::book::Knobs;
use crustacean_native_network::{
    cluster::Coordinator,
    seat::{Seat, resolve},
    service::Inbox,
    station::{Native, NativeNetwork},
};
use crustacean_reactor::{
    journal::Silence,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::{
    fault::Fault, host::Host, priority::Priority, shared::Shared, tasks::TaskId,
};
use crustacean_tls::settings::Settings;
use crustacean_transport::{entrance::Entrance, station::Role};
use crustacean_wire::{
    interface::common::{PingRequest, Void},
    uid::Uid,
};

const TOKEN: u64 = 7;

fn reactor() -> Reactor {
    Reactor::new(Pace::default(), Silence).unwrap()
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn client(reactor: &Reactor) -> NativeNetwork {
    let settings = Settings::default();
    Native::open(
        reactor.clone(),
        Role::Client,
        NOWHERE,
        &Knobs::default(),
        settings,
    )
}

fn serve(reactor: &Reactor, port: u16) {
    let primary: Address = format!("127.0.0.1:{port}").parse().unwrap();
    let own = Contact {
        primary,
        secondary: None,
    };
    let settings = Settings::default();
    let network = Native::open(
        reactor.clone(),
        Role::Server,
        own,
        &Knobs::default(),
        settings,
    );
    let token = Uid::well_known(TOKEN);
    let inbox: Inbox<PingRequest> =
        Inbox::well_known(&network, token, Priority::DEFAULT_ENDPOINT).unwrap();
    TaskId::spawn(Entrance(network).listen(primary), |_| {});
    let answering = async move {
        loop {
            inbox.next().await?.caller.answer(Ok(Void {}));
        }
    };
    TaskId::spawn(answering, |_: Result<(), Fault>| {});
}

fn named(text: &str) -> Coordinator {
    let coordinator: Coordinator = text.parse().unwrap();
    assert!(coordinator.name().is_some(), "{text}");
    coordinator
}

#[test]
fn a_name_stands_for_its_address() {
    let reactor = reactor();
    let client = client(&reactor);
    let asking = async move {
        let sealed = named("localhost:4500:tls");
        let sealed = resolve(&client, sealed.name().unwrap()).await?;
        let unknown = named("no-such-host.invalid:4500");
        let unknown = resolve(&client, unknown.name().unwrap()).await;
        let too_high = named("localhost:70000");
        let too_high = resolve(&client, too_high.name().unwrap()).await;
        Ok((sealed, unknown, too_high))
    };
    let (sealed, unknown, too_high) = reactor.block_on(asking).unwrap().unwrap();
    assert_eq!(sealed.to_string(), "127.0.0.1:4500:tls(fromHostname)");
    assert_eq!(sealed.origin, Origin::Hostname);
    let lost = Err(ErrorCode::LOOKUP_FAILED);
    assert_eq!(unknown.map_err(|fault| fault.code), lost);
    assert_eq!(too_high.map_err(|fault| fault.code), lost);
}

#[test]
fn a_coordinator_is_reached_by_its_name() {
    let reactor = reactor();
    let port = free_port();
    serve(&reactor, port);
    let client = client(&reactor);
    let asking = async move {
        let name = named(&format!("localhost:{port}"));
        let seat = Seat::at(&client, &name, TOKEN);
        seat.attempt(|reply| PingRequest { reply }).await?;
        seat.insist(|reply| PingRequest { reply }).await.map(drop)
    };
    assert_eq!(reactor.block_on(asking).unwrap(), Ok(()));
}

#[test]
fn a_request_waits_until_the_named_server_starts() {
    let reactor = reactor();
    let port = free_port();
    let (client, host) = (client(&reactor), reactor.clone());
    let asking = async move {
        let asked = Shared::launch(async move {
            let name = named(&format!("localhost:{port}"));
            let seat = Seat::at(&client, &name, TOKEN);
            seat.insist(|reply| PingRequest { reply }).await.map(drop)
        });
        host.pause(0.5, Priority::DEFAULT_DELAY).await?;
        assert_eq!(asked.promised().outcome(), None);
        serve(&host, port);
        asked.promised().await
    };
    assert_eq!(reactor.block_on(asking).unwrap(), Ok(()));
}
