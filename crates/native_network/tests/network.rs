use std::{cell::Cell, rc::Rc};

use crustacean_core::{
    address::{Address, Contact},
    error::ErrorCode,
};
use crustacean_native_network::{
    rules::USUAL,
    service::{Inbox, Place, Remote},
    station::{Native, NativeNetwork},
};
use crustacean_reactor::{
    journal::Silence,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority, tasks::TaskId};
use crustacean_transport::{
    entrance::Entrance,
    station::{Role, Station},
};
use crustacean_wire::interface::common::{PingRequest, Void};

fn reactor() -> Reactor {
    Reactor::new(Pace::default(), Silence).unwrap()
}

fn contact(place: &str) -> Contact {
    Contact {
        primary: place.parse::<Address>().unwrap(),
        secondary: None,
    }
}

fn server(reactor: &Reactor) -> NativeNetwork {
    let own = contact("127.0.0.1:0");
    let network = Native::open(reactor.clone(), Role::Server, own, USUAL);
    let listening = Entrance(network.clone()).listen(own.primary);
    TaskId::spawn(listening, |_| {});
    network
}

fn client(reactor: &Reactor) -> NativeNetwork {
    Native::open(reactor.clone(), Role::Client, contact("127.0.0.1:1"), USUAL)
}

fn serve(network: &NativeNetwork) -> Place {
    let inbox: Inbox<PingRequest> = Inbox::open(network, Priority::DEFAULT_ENDPOINT);
    let place = Place {
        contact: network.station().contact(),
        token: inbox.token(),
    };
    let answered = Cell::new(0);
    TaskId::spawn(
        async move {
            loop {
                let asked = inbox.next().await?;
                answered.set(answered.get() + 1);
                match answered.get() % 5 {
                    0 => drop(asked),
                    _ => asked.caller.answer(Ok(Void {})),
                }
            }
        },
        |_: Result<(), Fault>| {},
    );
    place
}

fn remote(network: &NativeNetwork, place: Place) -> Remote<PingRequest> {
    Remote::at(network, place)
}

#[test]
fn a_request_travels_over_a_socket_and_comes_back() {
    let reactor = reactor();
    let (server, client) = (server(&reactor), client(&reactor));
    let place = serve(&server);
    let asking = async move {
        let remote = remote(&client, place);
        let mut outcomes = Vec::new();
        for _ in 0..10 {
            let outcome = remote.ask(|reply| PingRequest { reply }).await;
            outcomes.push(outcome.err().map(|fault| fault.code));
        }
        Ok(outcomes)
    };
    let outcomes = reactor.block_on(asking).unwrap().unwrap();
    let expected: Vec<Option<ErrorCode>> = (1..=10)
        .map(|number| (number % 5 == 0).then_some(ErrorCode::BROKEN_PROMISE))
        .collect();
    assert_eq!(outcomes, expected);
}

#[test]
fn many_requests_share_one_connection() {
    let reactor = reactor();
    let (server, client) = (server(&reactor), client(&reactor));
    let place = serve(&server);
    let asking = async move {
        let remote = Rc::new(remote(&client, place));
        let asked = (0..2_000).map(|_| {
            let remote = remote.clone();
            async move { remote.ask(|reply| PingRequest { reply }).await.is_ok() }
        });
        Ok(futures::future::join_all(asked).await)
    };
    let answered = reactor.block_on(asking).unwrap().unwrap();
    let answered = answered.into_iter().filter(|is_answered| *is_answered);
    assert_eq!(answered.count(), 1_600);
}

#[test]
fn a_missing_server_is_noticed() {
    let reactor = reactor();
    let client = client(&reactor);
    let host = reactor.clone();
    let asking = async move {
        let place = Place {
            contact: contact("127.0.0.1:9"),
            token: client.station().random_id(),
        };
        let remote = remote(&client, place);
        let began = host.now();
        let outcome = remote.ask(|reply| PingRequest { reply }).await;
        assert!(host.now() - began < 1.0);
        Ok(outcome.err().map(|fault| fault.code))
    };
    let outcome = reactor.block_on(asking).unwrap().unwrap();
    assert_eq!(outcome, Some(ErrorCode::REQUEST_MAYBE_DELIVERED));
}
