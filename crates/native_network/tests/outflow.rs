use std::rc::Rc;

use crustacean_core::{
    address::{Address, Contact},
    error::ErrorCode,
    key::KeyRange,
    version::Version,
};
use crustacean_knobs::book::Knobs;
use crustacean_native_network::{
    service::{Asked, Inbox, Interface, Outflow, Place},
    station::{Native, NativeNetwork},
    streaming::Streaming,
};
use crustacean_reactor::{
    journal::Silence,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::{eventual::Eventual, fault::Fault, priority::Priority, tasks::TaskId};
use crustacean_tls::settings::Settings;
use crustacean_transport::{
    entrance::Entrance,
    station::{Role, Station},
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::SpanContext,
        feeds::{ChangeFeedStreamReply, ChangeFeedStreamRequest, VersionedMutations},
        proxy::MutationRecord,
    },
    uid::Uid,
};

const NO_SPAN: SpanContext = SpanContext {
    trace: Uid {
        first: 0,
        second: 0,
    },
    span: 0,
    flags: 0,
};
const REPLY_BYTES: i64 = 80 + 32 + 44 + 2;

struct Meeting {
    streaming: Streaming<ChangeFeedStreamReply>,
    outflow: Rc<Outflow<ChangeFeedStreamReply>>,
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

impl Meeting {
    async fn with_room_for(
        server: &NativeNetwork,
        client: &NativeNetwork,
        replies: i64,
    ) -> Result<Self, Fault> {
        let requests: Inbox<ChangeFeedStreamRequest> =
            Inbox::open(server, Priority::DEFAULT_ENDPOINT);
        let place = Place {
            contact: server.station().contact(),
            token: requests.token(),
        };
        let interface = Rc::new(Interface::at(client, place));
        let streaming = Streaming::open(&interface, 0, |reply| ChangeFeedStreamRequest {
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
        });
        let Asked { caller, .. } = requests.next().await?;
        let outflow = Outflow::open(caller, replies * REPLY_BYTES);
        Ok(Self {
            streaming,
            outflow: Rc::new(outflow.unwrap()),
        })
    }

    fn send(&self, version: i64) -> Result<(), Fault> {
        self.outflow.send(|consignment| ChangeFeedStreamReply {
            acknowledge: consignment.acknowledge,
            sequence: consignment.sequence,
            mutations: vec![VersionedMutations {
                mutations: vec![MutationRecord::set("k".into(), "v".into())],
                version: Version(version),
                known_committed: Version::NONE,
            }],
            at_latest_version: Flag::Off,
            minimum_stream_version: Version::NONE,
            popped_version: Version::NONE,
        })
    }

    fn room(&self) -> Eventual<()> {
        let outflow = self.outflow.clone();
        Eventual::launch(async move { outflow.ready().await })
    }
}

fn played(play: impl AsyncFnOnce(NativeNetwork, NativeNetwork) -> Result<(), Fault> + 'static) {
    let reactor = Reactor::new(Pace::default(), Silence).unwrap();
    let (server, client) = (station(&reactor), station(&reactor));
    let outcome = reactor.block_on(async move { play(server, client).await });
    assert_eq!(outcome.unwrap(), Ok(()));
}

#[test]
fn replies_arrive_in_order_up_to_the_ending() {
    played(async |server, client| {
        let meeting = Meeting::with_room_for(&server, &client, 9).await?;
        (0..5).try_for_each(|version| meeting.send(version))?;
        meeting.outflow.end(ErrorCode::END_OF_STREAM);
        for version in 0..5 {
            let reply = meeting.streaming.next().await?;
            assert_eq!(reply.mutations[0].version, Version(version));
        }
        let ending = meeting.streaming.next().await.map(drop);
        assert_eq!(ending, Err(Fault::genuine(ErrorCode::END_OF_STREAM)));
        Ok(())
    });
}

#[test]
fn a_sender_waits_until_enough_is_read() {
    played(async |server, client| {
        let meeting = Meeting::with_room_for(&server, &client, 2).await?;
        meeting.send(0)?;
        assert!(meeting.room().is_settled());
        meeting.send(1)?;
        let room = meeting.room();
        assert!(!room.is_settled());
        meeting.streaming.next().await?;
        room.await?;
        meeting.send(2)?;
        assert!(!meeting.room().is_settled());
        Ok(())
    });
}

#[test]
fn a_sender_hears_that_nobody_listens_any_more() {
    played(async |server, client| {
        let meeting = Meeting::with_room_for(&server, &client, 1).await?;
        meeting.send(0)?;
        meeting.streaming.next().await?;
        meeting.room().await?;
        meeting.send(1)?;
        let room = meeting.room();
        let outflow = meeting.outflow.clone();
        drop(meeting);
        let obsolete = Err(Fault::genuine(ErrorCode::OPERATION_OBSOLETE));
        assert_eq!(room.await, obsolete);
        assert_eq!(outflow.ready().await, obsolete);
        Ok(())
    });
}
