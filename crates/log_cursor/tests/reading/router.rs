use std::{
    cell::RefCell,
    collections::{BTreeSet, VecDeque},
    rc::Rc,
};

use crate::cluster::{Change, Cluster, Paper, Record, Replica, for_each_seed};
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_cursor::{
    cursor::Shared,
    faults::{CONNECTION_FAILED, END_OF_STREAM, OPERATION_OBSOLETE, TIMED_OUT},
    launched::Launched,
    ledger::{Popped, Shape},
    message::Page,
    network::{
        Eagerness, Emptiness, Identity, LogNetwork, LogServer, Request, Settings, SmallReplies,
        Transport, Turn,
    },
    position::LogVersion,
    reader::{Reply, Spill},
    router::{Answer, Batching, Fetching, Limits, Outlet, Router, Source, Upstream},
    server::{Manner, ServerCursor, Stretch},
};
use crustacean_runtime::{
    event::{Reporter, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promise,
    tasks::TaskId,
};
use futures::{
    FutureExt, StreamExt,
    channel::mpsc::{UnboundedSender, unbounded},
    future::join_all,
};

const LARGEST_MESSAGE: usize = 40;
const ROUTED: Tag = Tag {
    locality: Locality::LOG_ROUTER,
    id: 0,
};
const START: Version = Version(5);
const END: Version = Version(120);
const READABLE: i64 = 15;

type Relay = Router<Cluster, Satellite>;
type Durable = Rc<RefCell<Vec<Version>>>;

struct Satellite {
    cluster: Cluster,
    source: Replica,
    remotes: u16,
    durable: Durable,
}

impl Satellite {
    fn settings(&self) -> Rc<Settings> {
        Rc::new(Settings {
            transport: match self.cluster.dice.below(2) {
                0 => Transport::Requests,
                _ => Transport::Streams,
            },
            parallel_requests: 3,
            tracker_expiration: 600.0,
            reset_interval: 300.0,
            longest_latency: 5.0,
            full_reply_bytes: 64,
            small_replies: SmallReplies::Ignored,
            stats_interval: 10.0,
            slow_replies: 2.0,
            slow_ratio: 0.5,
            outstanding_messages: 40,
            gathering_delay: 0.05,
            prefetched_epochs: 10,
        })
    }
}

impl Upstream for Satellite {
    type Page = Paper;
    type Signal = Change;

    fn next_change(&self) -> Change {
        self.source.next_change()
    }

    fn peek(&self, begin: Version, _source: Source) -> Result<Option<Shared<Paper>>, Fault> {
        let stretch = Stretch {
            tag: ROUTED,
            begin,
            end: END,
        };
        let manner = Manner {
            emptiness: Emptiness::Awaited,
            eagerness: Eagerness::Parallel,
        };
        Ok(Some(ServerCursor::new(
            self.cluster.clone(),
            self.source.clone(),
            self.settings(),
            stretch,
            manner,
        )))
    }

    fn pop(&self, to: Version) -> Result<(), Fault> {
        let everywhere = self.durable.borrow().iter().copied().min();
        assert!(everywhere.is_some_and(|durable| to <= durable));
        Ok(())
    }

    fn destinations(&self, tags: &[[u8; Tag::ENCODED_SIZE]]) -> Result<Vec<u16>, Fault> {
        Ok(tags
            .iter()
            .map(|tag| u16::from_le_bytes([tag[1], tag[2]]) % self.remotes)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect())
    }

    fn note_location(&self, _location: Option<Identity>) {}

    fn note_fetch(&self, _fetching: Fetching) {}

    fn note_fetched(&self, seconds: f64) {
        assert!(seconds >= 0.0);
    }

    fn note_held_back(&self, seconds: f64) {
        assert!(seconds >= 0.0);
    }
}

fn write_history(cluster: &Cluster) -> Vec<Record> {
    let dice = &cluster.dice;
    let sparsity = 1 + dice.below(12);
    (START.0..END.0)
        .filter(|_| dice.one_in(sparsity))
        .flat_map(|version| {
            (1..=1 + dice.below(4) as u32).map(move |sub| LogVersion {
                version: Version(version),
                sub,
            })
        })
        .map(|version| Record {
            version,
            tags: std::iter::once(ROUTED)
                .chain((0..dice.below(3)).map(|_| Tag {
                    locality: Locality(1),
                    id: dice.below(9) as u16,
                }))
                .collect(),
            body: (0..dice.below(40)).map(|_| dice.roll() as u8).collect(),
        })
        .collect()
}

fn meant_for(history: &[Record], remote: u16, remotes: u16) -> Vec<Record> {
    history
        .iter()
        .filter(|record| record.tags.iter().any(|tag| tag.id % remotes == remote))
        .cloned()
        .collect()
}

fn widest_gap(history: &[Record]) -> i64 {
    let versions = history.iter().map(|record| record.version.version.0);
    let reached: Vec<i64> = std::iter::once(START.0)
        .chain(versions)
        .chain([END.0])
        .collect();
    reached
        .windows(2)
        .map(|pair| pair[1] - pair[0])
        .max()
        .expect("there are two ends")
}

fn limits(cluster: &Cluster) -> Limits {
    let dice = &cluster.dice;
    Limits {
        shape: Shape {
            block_bytes: dice.within(1..200),
            largest_message: LARGEST_MESSAGE,
            full_reply_bytes: dice.within(1..150),
        },
        readable_versions: READABLE,
        versions_in_flight: dice.within(20..200) as i64,
        parallel_requests: 3,
        tracker_expiration: 2.0 + dice.fraction() * 30.0,
        peek_delay: 0.01,
        switch_patience: 1.0 + dice.fraction() * 60.0,
        batching: match dice.below(2) {
            0 => Batching::Disabled,
            _ => Batching::Within(0.5),
        },
        source: match dice.below(2) {
            0 => Source::Primary,
            _ => Source::Satellite,
        },
    }
}

struct Setup {
    cluster: Cluster,
    history: Vec<Record>,
    remotes: u16,
    router: Rc<Relay>,
    durable: Durable,
}

fn set_up(seed: u64) -> Setup {
    let cluster = Cluster::seeded(seed);
    let history = write_history(&cluster);
    let source = Replica::new(&cluster, history.clone());
    let remotes = 1 + cluster.dice.below(4) as u16;
    let mut now = 0.0;
    (START.0..=END.0).for_each(|version| {
        now += cluster.dice.fraction() / 4.0;
        let source = source.clone();
        cluster.after(now, move || source.reach(Version(version)));
    });
    (0..cluster.dice.below(3)).for_each(|_| {
        let source = source.clone();
        cluster.after(cluster.dice.fraction() * 15.0, move || source.restart());
    });
    let durable: Durable = Rc::new(RefCell::new(vec![Version(0); usize::from(remotes)]));
    let satellite = Satellite {
        cluster: cluster.clone(),
        source,
        remotes,
        durable: durable.clone(),
    };
    let router = Router::new(cluster.clone(), satellite, limits(&cluster), START, remotes);
    start(router.clone().pull());
    start(router.clone().expire_trackers());
    Setup {
        cluster,
        history,
        remotes,
        router,
        durable,
    }
}

fn start(work: impl Future<Output = Result<(), Fault>> + 'static) {
    TaskId::detach(
        work.map(|outcome| outcome.expect("the router keeps going"))
            .boxed_local(),
    );
}

struct Mailbox(Promise<Reply<Vec<u8>>>);

impl Answer for Mailbox {
    fn send(&self, reply: Reply<Vec<u8>>) -> Result<(), Fault> {
        self.0.settle(Ok(reply));
        Ok(())
    }

    fn fail(&self, fault: Fault) {
        self.0.settle(Err(fault));
    }
}

struct Remote {
    cluster: Cluster,
    router: Rc<Relay>,
    tag: Tag,
    widest_gap: i64,
    durable: Durable,
}

impl Remote {
    fn request(&self, begin: Version, turn: Option<Turn>) -> Request {
        Request {
            begin,
            tag: self.tag,
            emptiness: Emptiness::Awaited,
            spill: Spill::Partial,
            turn,
        }
    }

    async fn travel(&self) -> Result<(), Fault> {
        let seconds = self.cluster.dice.fraction() / 4.0;
        self.cluster.pause(seconds, Priority::DEFAULT_DELAY).await
    }

    async fn ask(self: Rc<Self>, request: Request) -> Result<Reply<Vec<u8>>, Fault> {
        self.travel().await?;
        let promise = Promise::default();
        let answered = promise.promised();
        let _served = Launched::start(self.router.clone().serve(request, Mailbox(promise)));
        let reply = answered.await?;
        self.travel().await?;
        Ok(reply)
    }

    async fn consume(&self, reply: &Reply<Vec<u8>>, contents: &mut Vec<u8>) -> Result<(), Fault> {
        contents.extend(&reply.page);
        self.check_buffering();
        if self.cluster.dice.one_in(4) {
            self.travel().await?;
        }
        let popped = Popped {
            version: reply.end,
            durable: Version(reply.end.0 - 1),
        };
        self.durable.borrow_mut()[usize::from(self.tag.id)] = popped.durable;
        self.router.clone().pop(self.tag, popped, || {}).await
    }

    fn check_buffering(&self) {
        let status = self.router.status();
        let limit = READABLE.max(self.widest_gap);
        assert!(status.version <= START || status.version.0 - status.min_popped.0 <= limit);
        assert!(status.popped <= status.known_committed);
    }

    async fn follow(self: Rc<Self>) -> Result<Vec<u8>, Fault> {
        let mut contents = Vec::new();
        let mut begin = START;
        while begin < END {
            begin = self
                .clone()
                .follow_until_reset(begin, &mut contents)
                .await?;
        }
        Ok(contents)
    }

    async fn follow_until_reset(
        self: Rc<Self>,
        start: Version,
        contents: &mut Vec<u8>,
    ) -> Result<Version, Fault> {
        let cursor = self.cluster.random_identity();
        let mut begin = start;
        let mut sequences = 0..;
        let mut next = || {
            let turn = sequences.next().map(|sequence| Turn { cursor, sequence });
            Launched::start(self.clone().ask(self.request(start, turn)))
        };
        let mut underway: VecDeque<_> = (0..3).map(|_| next()).collect();
        while let Some(oldest) = underway.pop_front() {
            match oldest.promised().await {
                Ok(reply) => {
                    assert_eq!(reply.begin, Some(begin));
                    assert!(reply.end >= begin);
                    begin = reply.end;
                    self.consume(&reply, contents).await?;
                    if begin >= END {
                        underway.clear();
                    } else {
                        underway.push_back(next());
                    }
                }
                Err(fault) => {
                    assert!([OPERATION_OBSOLETE, TIMED_OUT].contains(&fault.code));
                    underway.clear();
                }
            }
        }
        Ok(begin)
    }

    async fn listen(self: Rc<Self>) -> Result<Vec<u8>, Fault> {
        let mut contents = Vec::new();
        let mut begin = START;
        let (sender, mut receiver) = unbounded();
        let pipe = Pipe {
            cluster: self.cluster.clone(),
            sender: RefCell::new(sender),
        };
        let request = self.request(begin, None);
        let _streaming = Launched::start(self.router.clone().stream(request, pipe));
        while begin < END {
            let reply: Reply<Vec<u8>> = receiver.next().await.expect("the stream stays open")?;
            assert_eq!(reply.begin, Some(begin));
            begin = reply.end;
            self.consume(&reply, &mut contents).await?;
        }
        Ok(contents)
    }
}

struct Pipe {
    cluster: Cluster,
    sender: RefCell<UnboundedSender<Result<Reply<Vec<u8>>, Fault>>>,
}

impl Answer for Pipe {
    fn send(&self, reply: Reply<Vec<u8>>) -> Result<(), Fault> {
        let _sent = self.sender.borrow().unbounded_send(Ok(reply));
        Ok(())
    }

    fn fail(&self, fault: Fault) {
        let _sent = self.sender.borrow().unbounded_send(Err(fault));
    }
}

impl Outlet for Pipe {
    fn ready(&self) -> Operation<()> {
        match self.cluster.dice.below(2) {
            0 => std::future::ready(Ok(())).boxed_local(),
            _ => self.cluster.pause(0.02, Priority::DEFAULT_DELAY),
        }
    }

    fn peer(&self) -> String {
        "1.2.3.4:5".to_owned()
    }
}

fn remotes_of(setup: &Setup) -> Vec<Rc<Remote>> {
    (0..setup.remotes)
        .map(|id| {
            Rc::new(Remote {
                cluster: setup.cluster.clone(),
                router: setup.router.clone(),
                tag: Tag {
                    locality: Locality::REMOTE_LOG,
                    id,
                },
                widest_gap: widest_gap(&setup.history),
                durable: setup.durable.clone(),
            })
        })
        .collect()
}

fn check_large_messages(setup: &Setup) {
    let notices = setup.cluster.notices(c"LargeMessage");
    let expected: usize = (0..setup.remotes)
        .flat_map(|remote| meant_for(&setup.history, remote, setup.remotes))
        .filter(|record| record.encoded().len() - 4 > LARGEST_MESSAGE)
        .count();
    assert_eq!(notices.len(), expected);
    assert!(
        notices
            .iter()
            .all(|notice| notice.reporter == Reporter::Nobody)
    );
}

fn check_deliveries(setup: &Setup, deliveries: Vec<Result<Vec<u8>, Fault>>) {
    deliveries
        .into_iter()
        .zip(0..)
        .for_each(|(contents, remote)| {
            let expected = Paper::printed(&meant_for(&setup.history, remote, setup.remotes));
            let expected = expected.bytes().to_vec();
            assert_eq!(contents, Ok(expected));
        });
    check_large_messages(setup);
}

#[test]
fn every_remote_log_receives_its_messages_through_sequenced_requests() {
    for_each_seed(1..=1000, |seed| {
        let setup = set_up(seed);
        let readers = remotes_of(&setup).into_iter().map(Remote::follow);
        let deliveries = setup.cluster.run(join_all(readers.collect::<Vec<_>>()));
        check_deliveries(&setup, deliveries);
    });
}

#[test]
fn every_remote_log_receives_its_messages_through_a_stream() {
    for_each_seed(1..=1000, |seed| {
        let setup = set_up(seed);
        let readers = remotes_of(&setup).into_iter().map(Remote::listen);
        let deliveries = setup.cluster.run(join_all(readers.collect::<Vec<_>>()));
        check_deliveries(&setup, deliveries);
        assert!(setup.router.status().streams <= usize::from(setup.remotes));
    });
}

#[test]
fn versions_before_the_start_are_obsolete_and_later_ones_can_report_emptiness() {
    let setup = set_up(3);
    let remote = remotes_of(&setup).remove(0);
    let early = remote.request(Version(START.0 - 1), None);
    let outcome = setup.cluster.run(remote.clone().ask(early));
    assert_eq!(
        outcome.map(|reply| reply.end),
        Err(Fault::genuine(OPERATION_OBSOLETE))
    );
    let blocked = Request {
        emptiness: Emptiness::Reported,
        ..remote.request(Version(END.0 * 2), None)
    };
    let outcome = setup.cluster.run(remote.ask(blocked));
    assert_eq!(
        outcome.map(|reply| reply.end),
        Err(Fault::genuine(END_OF_STREAM))
    );
}

const FOREIGN: Tag = Tag {
    locality: Locality(1),
    id: 0,
};

#[test]
fn a_foreign_locality_ends_the_request_with_an_internal_error() {
    let setup = set_up(5);
    let remote = remotes_of(&setup).remove(0);
    let foreign = Request {
        tag: FOREIGN,
        ..remote.request(START, None)
    };
    let mailbox = Mailbox(Promise::default());
    let served = setup.router.clone().serve(foreign, mailbox);
    assert_eq!(setup.cluster.run(served), Err(Fault::INTERNAL));
    let pipe = Pipe {
        cluster: setup.cluster.clone(),
        sender: RefCell::new(unbounded().0),
    };
    let streamed = setup.router.clone().stream(foreign, pipe);
    assert_eq!(setup.cluster.run(streamed), Err(Fault::INTERNAL));
    assert_eq!(ends_of_streams(&setup), [Some(Fault::INTERNAL)]);
    let popped = Popped {
        version: END,
        durable: END,
    };
    let forgotten = setup.router.clone().pop(FOREIGN, popped, || {});
    assert_eq!(setup.cluster.run(forgotten), Err(Fault::INTERNAL));
}

#[test]
fn extreme_versions_and_unknown_tags_are_answered() {
    let setup = set_up(6);
    let remote = remotes_of(&setup).remove(0);
    let oldest = remote.request(Version(i64::MIN), None);
    let outcome = setup.cluster.run(remote.clone().ask(oldest));
    assert_eq!(
        outcome.map(|reply| reply.end),
        Err(Fault::genuine(OPERATION_OBSOLETE))
    );
    let newest = Request {
        emptiness: Emptiness::Reported,
        ..remote.request(Version(i64::MAX), None)
    };
    let outcome = setup.cluster.run(remote.clone().ask(newest));
    assert_eq!(
        outcome.map(|reply| reply.end),
        Err(Fault::genuine(END_OF_STREAM))
    );
    let unknown = Tag {
        locality: Locality::REMOTE_LOG,
        id: u16::MAX,
    };
    [i64::MIN, i64::MAX].into_iter().for_each(|version| {
        let popped = Popped {
            version: Version(version),
            durable: Version(0),
        };
        let forgotten = setup.router.clone().pop(unknown, popped, || {});
        assert_eq!(setup.cluster.run(forgotten), Ok(()));
    });
}

fn ends_of_streams(setup: &Setup) -> Vec<Option<Fault>> {
    let notices = setup.cluster.notices(c"LogRouterPeekStreamEnd");
    notices
        .into_iter()
        .map(|event| {
            let details: Vec<_> = event.details.iter().map(|detail| &*detail.name).collect();
            assert_eq!(event.reporter, Reporter::Host);
            assert_eq!(event.severity, Severity::Debug);
            assert_eq!(details, [c"Tag", c"PeerAddr", c"PeerAddress"]);
            event.fault
        })
        .collect()
}

#[test]
fn every_end_of_a_stream_is_logged() {
    let setup = set_up(7);
    let remote = remotes_of(&setup).remove(0);
    let open = |begin: Version| {
        let pipe = Pipe {
            cluster: setup.cluster.clone(),
            sender: RefCell::new(unbounded().0),
        };
        let request = remote.request(begin, None);
        Launched::start(setup.router.clone().stream(request, pipe))
    };
    let waiting = open(START);
    assert_eq!(setup.router.status().streams, 1);
    assert!(ends_of_streams(&setup).is_empty());
    drop(waiting);
    assert_eq!(setup.router.status().streams, 0);
    assert_eq!(ends_of_streams(&setup), [Some(Fault::CANCELLED)]);
    let refused = open(Version(START.0 - 1));
    assert_eq!(setup.cluster.run(refused.promised()), Ok(()));
    let obsolete = Fault::genuine(OPERATION_OBSOLETE);
    assert_eq!(
        ends_of_streams(&setup),
        [Some(Fault::CANCELLED), Some(obsolete)]
    );
    assert_eq!(setup.router.status().streams, 0);
}

#[derive(Clone, Copy)]
enum Departure {
    BeforeReady,
    BeforeSend,
}

struct Departed {
    departure: Departure,
    fault: Fault,
    refusals: Rc<RefCell<Vec<Fault>>>,
}

impl Answer for Departed {
    fn send(&self, _reply: Reply<Vec<u8>>) -> Result<(), Fault> {
        Err(self.fault)
    }

    fn fail(&self, fault: Fault) {
        self.refusals.borrow_mut().push(fault);
    }
}

impl Outlet for Departed {
    fn ready(&self) -> Operation<()> {
        let outcome = match self.departure {
            Departure::BeforeReady => Err(self.fault),
            Departure::BeforeSend => Ok(()),
        };
        std::future::ready(outcome).boxed_local()
    }

    fn peer(&self) -> String {
        "1.2.3.4:5".to_owned()
    }
}

#[test]
fn a_peer_that_went_away_ends_only_its_stream() {
    let obsolete = Fault::genuine(OPERATION_OBSOLETE);
    let broken = Fault::genuine(CONNECTION_FAILED);
    let departures = [Departure::BeforeReady, Departure::BeforeSend];
    departures.into_iter().for_each(|departure| {
        let setup = set_up(8);
        let remote = remotes_of(&setup).remove(0);
        let refusals = Rc::default();
        let stream = |fault: Fault| {
            let outlet = Departed {
                departure,
                fault,
                refusals: Rc::clone(&refusals),
            };
            let request = remote.request(START, None);
            setup
                .cluster
                .run(setup.router.clone().stream(request, outlet))
        };
        assert_eq!(stream(obsolete), Ok(()));
        assert_eq!(stream(broken), Err(broken));
        assert_eq!(*refusals.borrow(), [obsolete]);
        assert_eq!(ends_of_streams(&setup), [Some(obsolete), Some(broken)]);
        assert_eq!(setup.router.status().streams, 0);
    });
}
