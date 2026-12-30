use std::rc::Rc;

use crustacean_core::{
    address::{Address, Contact},
    error::ErrorCode,
    key::KeyRange,
    version::Version,
};
use crustacean_knobs::book::Knobs;
use crustacean_native_network::{
    service::{Interface, Notices, Place},
    station::{Native, NativeNetwork},
    streaming::Streaming,
};
use crustacean_reactor::{
    journal::Silence,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::{fault::Fault, priority::Priority, tasks::TaskId};
use crustacean_tls::settings::Settings;
use crustacean_transport::{
    entrance::Entrance,
    network::Manner,
    station::{Role, Station},
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::SpanContext,
        feeds::{ChangeFeedStreamReply, ChangeFeedStreamRequest, VersionedMutations},
        proxy::MutationRecord,
        stream::Acknowledgement,
    },
    uid::Uid,
};

type Receipt = Result<Acknowledgement, ErrorCode>;

const NO_SPAN: SpanContext = SpanContext {
    trace: Uid {
        first: 0,
        second: 0,
    },
    span: 0,
    flags: 0,
};

struct Feed {
    network: NativeNetwork,
    requests: Notices<ChangeFeedStreamRequest>,
    receipts: Notices<Receipt>,
}

fn station(reactor: &Reactor) -> NativeNetwork {
    let own = Contact {
        primary: "127.0.0.1:0".parse::<Address>().unwrap(),
        secondary: None,
    };
    let network = Native::open(
        reactor.clone(),
        Role::Server,
        own,
        &Knobs::default(),
        Settings::default(),
    );
    let listening = Entrance(network.clone()).listen(own.primary);
    TaskId::spawn(listening, |_| {});
    network
}

impl Feed {
    fn open(reactor: &Reactor) -> Self {
        let network = station(reactor);
        Self {
            requests: Notices::open(&network, Priority::DEFAULT_ENDPOINT),
            receipts: Notices::open(&network, Priority::DEFAULT_ENDPOINT),
            network,
        }
    }

    fn streaming(&self, client: &NativeNetwork) -> Streaming<ChangeFeedStreamReply> {
        let place = Place {
            contact: self.network.station().contact(),
            token: self.requests.token(),
        };
        let interface = Rc::new(Interface::at(client, place));
        Streaming::open(&interface, 0, |reply| ChangeFeedStreamRequest {
            feed: "feed".into(),
            begin: Version(1),
            end: Version(9),
            range: KeyRange::until_key("z".into()),
            reply,
            span: NO_SPAN,
            reply_buffer_size: -1,
            can_read_popped: Flag::On,
            id: Uid::random(),
            options: None,
            encrypted: Flag::Off,
        })
    }

    async fn asked(&self, client: &NativeNetwork) -> Result<Place, Fault> {
        let request = self.requests.next().await?;
        Ok(Place {
            contact: client.station().contact(),
            token: request.reply.token(),
        })
    }

    fn send(&self, place: Place, reply: Result<ChangeFeedStreamReply, ErrorCode>) {
        place
            .send(&self.network, &reply, Manner::Connected)
            .unwrap();
    }

    fn reply(&self, sequence: u16) -> ChangeFeedStreamReply {
        ChangeFeedStreamReply {
            acknowledge: (sequence == 0).then(|| self.receipts.token()),
            sequence,
            mutations: vec![VersionedMutations {
                mutations: vec![MutationRecord::set("k".into(), "v".into())],
                version: Version(sequence.into()),
                known_committed: Version::NONE,
            }],
            at_latest_version: Flag::Off,
            minimum_stream_version: Version::NONE,
            popped_version: Version::NONE,
        }
    }
}

fn played(play: impl AsyncFnOnce(Feed, NativeNetwork) -> Result<(), Fault> + 'static) {
    let reactor = Reactor::new(Pace::default(), Silence).unwrap();
    let (feed, client) = (Feed::open(&reactor), station(&reactor));
    let outcome = reactor.block_on(async move { play(feed, client).await });
    assert_eq!(outcome.unwrap(), Ok(()));
}

#[test]
fn every_reply_is_read_and_acknowledged_before_the_ending() {
    played(async |feed, client| {
        let stream = feed.streaming(&client);
        let place = feed.asked(&client).await?;
        [0, 1]
            .iter()
            .for_each(|sequence| feed.send(place, Ok(feed.reply(*sequence))));
        feed.send(place, Err(ErrorCode::END_OF_STREAM));
        let expected = 80 + 32 + 44 + 2;
        for number in 1..=2 {
            let reply = stream.next().await?;
            assert_eq!(i64::from(reply.sequence), number - 1);
            let bytes = number * expected;
            assert_eq!(feed.receipts.next().await?, Ok(Acknowledgement { bytes }));
        }
        let ending = stream.next().await.map_err(|fault| fault.code);
        assert_eq!(ending, Err(ErrorCode::END_OF_STREAM));
        Ok(())
    });
}

#[test]
fn a_server_hears_that_its_listener_has_left() {
    played(async |feed, client| {
        let stream = feed.streaming(&client);
        let place = feed.asked(&client).await?;
        feed.send(place, Ok(feed.reply(0)));
        stream.next().await?;
        assert!(feed.receipts.next().await?.is_ok());
        drop(stream);
        let farewell = feed.receipts.next().await?;
        assert_eq!(farewell, Err(ErrorCode::OPERATION_OBSOLETE));
        Ok(())
    });
}

#[test]
fn a_listener_who_left_early_is_excused_with_the_first_reply() {
    played(async |feed, client| {
        drop(feed.streaming(&client));
        let place = feed.asked(&client).await?;
        feed.send(place, Ok(feed.reply(0)));
        let farewell = feed.receipts.next().await?;
        assert_eq!(farewell, Err(ErrorCode::OPERATION_OBSOLETE));
        Ok(())
    });
}

#[test]
fn a_gap_between_replies_breaks_the_stream() {
    played(async |feed, client| {
        let stream = feed.streaming(&client);
        let place = feed.asked(&client).await?;
        [0, 2]
            .iter()
            .for_each(|sequence| feed.send(place, Ok(feed.reply(*sequence))));
        let failed = stream.failed();
        stream.next().await?;
        let broken = stream.next().await.map_err(|fault| fault.code);
        assert_eq!(broken, Err(ErrorCode::CONNECTION_FAILED));
        assert_eq!(failed.await.map_err(|fault| fault.code), broken.map(drop));
        Ok(())
    });
}
