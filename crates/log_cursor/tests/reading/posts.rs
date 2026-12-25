use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log_cursor::{
    crew::Crew,
    cursor::Shared,
    faults::{END_OF_STREAM, WORKER_REMOVED},
    launched::Launched,
    ledger::{Popped, Shape},
    network::{Emptiness, Identity, Request, Signal},
    post::{
        Appointment, Listing, Office, PeekCall, PopCall, Post, Receipt, Reign, Stage, StreamCall,
    },
    reader::{Reply, Spill},
    router::{Answer, Batching, Fetching, Limits, Outlet, Pops, Router, Source, Upstream},
};
use crustacean_runtime::{
    event::{Severity, Value},
    fault::Fault,
    host::Operation,
    promise::{Promise, Promised},
    trigger::{Trigger, Watched},
};
use futures::{
    FutureExt, StreamExt,
    channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded},
};

use crate::cluster::{Cluster, Paper};

const RECRUITED: u64 = 7;
const START: Version = Version(100);
const REMOTE: Tag = Tag {
    locality: Locality::REMOTE_LOG,
    id: 0,
};
const FOREIGN: Tag = Tag {
    locality: Locality(1),
    id: 0,
};
const REIGN: Reign = Reign {
    recovery_count: RECRUITED,
    stage: Stage::Recovering,
    listing: Listing::Listed,
};
const RECOVERED: Reign = Reign {
    stage: Stage::FullyRecovered,
    ..REIGN
};

type Log<T> = Rc<RefCell<Vec<T>>>;

struct Bell(Promised<()>);

impl Signal for Bell {
    fn wait(&self) -> Operation<()> {
        self.0.clone().boxed_local()
    }
}

struct Silence {
    changed: Rc<Trigger>,
    pops: Log<Version>,
}

impl Upstream for Silence {
    type Page = Paper;
    type Signal = Bell;

    fn next_change(&self) -> Bell {
        Bell(self.changed.next())
    }

    fn peek(&self, _begin: Version, _source: Source) -> Result<Option<Shared<Paper>>, Fault> {
        Ok(None)
    }

    fn pop(&self, to: Version) -> Result<(), Fault> {
        self.pops.borrow_mut().push(to);
        Ok(())
    }

    fn destinations(&self, _tags: &[[u8; Tag::ENCODED_SIZE]]) -> Result<Vec<u16>, Fault> {
        Ok(Vec::new())
    }

    fn note_location(&self, _location: Option<Identity>) {}

    fn note_fetch(&self, _fetching: Fetching) {}

    fn note_fetched(&self, _seconds: f64) {}

    fn note_held_back(&self, _seconds: f64) {}
}

#[derive(Clone, Default)]
struct Refusals(Log<Fault>);

impl Answer for Refusals {
    fn send(&self, _reply: Reply<Vec<u8>>) -> Result<(), Fault> {
        Ok(())
    }

    fn fail(&self, fault: Fault) {
        self.0.borrow_mut().push(fault);
    }
}

impl Outlet for Refusals {
    fn ready(&self) -> Operation<()> {
        std::future::ready(Ok(())).boxed_local()
    }

    fn peer(&self) -> String {
        "1.2.3.4:5".to_owned()
    }
}

struct Stamp(Rc<Cell<usize>>);

impl Receipt for Stamp {
    fn acknowledge(&self) {
        self.0.set(self.0.get() + 1);
    }
}

struct Inbox<T>(Rc<RefCell<UnboundedReceiver<T>>>);

impl<T: 'static> Inbox<T> {
    fn next(&self) -> Operation<T> {
        let inbox = self.0.clone();
        std::future::poll_fn(move |context| inbox.borrow_mut().poll_next_unpin(context))
            .map(|call| call.ok_or(Fault::CANCELLED))
            .boxed_local()
    }
}

fn mailbox<T>() -> (UnboundedSender<T>, Inbox<T>) {
    let (sender, receiver) = unbounded();
    (sender, Inbox(Rc::new(RefCell::new(receiver))))
}

struct Desk {
    reign: Rc<Watched<Reign>>,
    waits: Rc<Cell<usize>>,
    changed: Rc<Trigger>,
    peeks: Inbox<PeekCall<Refusals>>,
    streams: Inbox<StreamCall<Refusals>>,
    pops: Inbox<PopCall<Stamp>>,
}

impl Office for Desk {
    type Answer = Refusals;
    type Outlet = Refusals;
    type Receipt = Stamp;

    fn reign(&self) -> Reign {
        self.reign.get()
    }

    fn next_reign(&self) -> Operation<()> {
        self.waits.set(self.waits.get() + 1);
        self.reign.next_change().boxed_local()
    }

    fn reconnect(&self) -> Result<(), Fault> {
        self.changed.fire();
        Ok(())
    }

    fn next_peek(&self) -> Operation<PeekCall<Refusals>> {
        self.peeks.next()
    }

    fn next_stream(&self) -> Operation<StreamCall<Refusals>> {
        self.streams.next()
    }

    fn next_pop(&self) -> Operation<PopCall<Stamp>> {
        self.pops.next()
    }
}

struct Scene {
    cluster: Cluster,
    reign: Rc<Watched<Reign>>,
    router: Rc<Router<Cluster, Silence>>,
    peeks: UnboundedSender<PeekCall<Refusals>>,
    streams: UnboundedSender<StreamCall<Refusals>>,
    pops: UnboundedSender<PopCall<Stamp>>,
    popped: Log<Version>,
    waits: Rc<Cell<usize>>,
    service: Launched<()>,
}

fn limits() -> Limits {
    Limits {
        shape: Shape {
            block_bytes: 100,
            largest_message: 100,
            full_reply_bytes: 100,
        },
        readable_versions: 10,
        versions_in_flight: 100,
        parallel_requests: 3,
        tracker_expiration: 60.0,
        peek_delay: 0.01,
        switch_patience: 60.0,
        batching: Batching::Disabled,
        source: Source::Primary,
    }
}

fn open(reign: Reign) -> Scene {
    let cluster = Cluster::seeded(1);
    let reign = Rc::new(Watched::new(reign));
    let changed = Rc::<Trigger>::default();
    let popped = Log::default();
    let silence = Silence {
        changed: changed.clone(),
        pops: popped.clone(),
    };
    let router = Router::new(cluster.clone(), silence, limits(), START, 1);
    let (peeks, incoming_peeks) = mailbox();
    let (streams, incoming_streams) = mailbox();
    let (pops, incoming_pops) = mailbox();
    let waits = Rc::<Cell<usize>>::default();
    let desk = Desk {
        reign: reign.clone(),
        waits: waits.clone(),
        changed,
        peeks: incoming_peeks,
        streams: incoming_streams,
        pops: incoming_pops,
    };
    let appointment = Appointment {
        tag: REMOTE,
        localities: 3,
        locality: Locality(2),
        start: START,
        recovery_count: RECRUITED,
        refresh_interval: 60.0,
    };
    let post = Post::new(cluster.clone(), router.clone(), desk, appointment);
    Scene {
        cluster,
        reign,
        router,
        peeks,
        streams,
        pops,
        popped,
        waits,
        service: Launched::start(post.hold()),
    }
}

impl Scene {
    fn stream(&self, tag: Tag, refusals: &Refusals) {
        let call = StreamCall {
            request: request(tag, Emptiness::Awaited),
            token: Identity([9, 8]),
            outlet: refusals.clone(),
        };
        assert!(self.streams.unbounded_send(call).is_ok());
    }

    fn pop(&self, tag: Tag, version: Version, acknowledged: &Rc<Cell<usize>>) {
        let call = PopCall {
            tag,
            popped: Popped {
                version,
                durable: Version(version.0 - 1),
            },
            receipt: Stamp(acknowledged.clone()),
        };
        assert!(self.pops.unbounded_send(call).is_ok());
    }

    fn departures(&self) -> Vec<Option<Fault>> {
        let notices = self.cluster.notices(c"LogRouterTerminated");
        notices.into_iter().map(|event| event.fault).collect()
    }
}

fn request(tag: Tag, emptiness: Emptiness) -> Request {
    Request {
        begin: START,
        tag,
        emptiness,
        spill: Spill::Partial,
        turn: None,
    }
}

#[test]
fn only_a_finished_recovery_allows_pops_and_only_a_later_one_displaces() {
    let stages = [
        Stage::Uninitialized,
        Stage::Recovering,
        Stage::FullyRecovered,
    ];
    let reigns = (RECRUITED - 1..=RECRUITED + 1).flat_map(|recovery_count| {
        stages.into_iter().flat_map(move |stage| {
            [Listing::Listed, Listing::Unlisted].map(|listing| Reign {
                recovery_count,
                stage,
                listing,
            })
        })
    });
    let displacing: Vec<Reign> = reigns
        .clone()
        .filter(|reign| reign.has_displaced(RECRUITED))
        .collect();
    let gone = |recovery_count, stage| Reign {
        recovery_count,
        stage,
        listing: Listing::Unlisted,
    };
    assert_eq!(
        displacing,
        [
            gone(RECRUITED, Stage::FullyRecovered),
            gone(RECRUITED + 1, Stage::Recovering),
            gone(RECRUITED + 1, Stage::FullyRecovered),
        ]
    );
    reigns.for_each(|reign| {
        let is_allowed = reign.stage == Stage::FullyRecovered && reign.recovery_count >= RECRUITED;
        assert_eq!(reign.pops(RECRUITED) == Pops::Allowed, is_allowed);
    });
}

#[test]
fn a_post_announces_itself_and_answers_calls() {
    let scene = open(REIGN);
    let started = scene.cluster.notices(c"LogRouterStart");
    let details: Vec<_> = started[0]
        .details
        .iter()
        .map(|detail| (detail.name.clone().into_owned(), detail.value.clone()))
        .collect();
    assert_eq!(
        details,
        [
            (c"Start".into(), Value::Number(START.0)),
            (c"Tag".into(), Value::from(REMOTE.to_string())),
            (c"Localities".into(), Value::Number(3)),
            (c"Locality".into(), Value::Number(2)),
        ]
    );
    let refusals = Refusals::default();
    let call = PeekCall {
        request: request(REMOTE, Emptiness::Reported),
        answer: refusals.clone(),
    };
    assert!(scene.peeks.unbounded_send(call).is_ok());
    assert_eq!(*refusals.0.borrow(), [Fault::genuine(END_OF_STREAM)]);
    scene.stream(REMOTE, &refusals);
    assert_eq!(scene.router.status().streams, 1);
    let opened = scene.cluster.notices(c"LogRouterPeekStream");
    assert_eq!(opened.len(), 1);
    assert_eq!(opened[0].severity, Severity::Debug);
    assert!(!scene.service.is_ready());
}

#[test]
fn pops_reach_the_log_system_only_after_a_full_recovery() {
    let scene = open(REIGN);
    let acknowledged = Rc::default();
    scene.pop(REMOTE, Version(110), &acknowledged);
    assert_eq!(acknowledged.get(), 1);
    assert!(scene.popped.borrow().is_empty());
    scene.reign.set(RECOVERED);
    scene.pop(REMOTE, Version(120), &acknowledged);
    assert_eq!(acknowledged.get(), 2);
    assert_eq!(*scene.popped.borrow(), [Version(0)]);
}

#[test]
fn every_answered_call_moves_the_post_to_the_front_of_those_waiting_for_a_reign() {
    let scene = open(REIGN);
    let answered = |calls: usize| {
        let before = scene.waits.get();
        (0..calls).for_each(|_| scene.pop(REMOTE, Version(110), &Rc::default()));
        scene.waits.get() - before
    };
    assert_eq!(answered(1), 1);
    assert_eq!(answered(3), 3);
    scene.reign.set(RECOVERED);
    assert_eq!(answered(1), 1);
}

#[test]
fn a_displaced_post_closes_its_streams_and_ends_quietly() {
    let scene = open(REIGN);
    let refusals = Refusals::default();
    scene.stream(REMOTE, &refusals);
    scene.reign.set(RECOVERED);
    assert!(!scene.service.is_ready());
    scene.reign.set(Reign {
        listing: Listing::Unlisted,
        ..RECOVERED
    });
    assert_eq!(scene.service.promised().outcome(), Some(Ok(())));
    assert_eq!(scene.departures(), [Some(Fault::genuine(WORKER_REMOVED))]);
    assert_eq!(scene.router.status().streams, 0);
    assert!(refusals.0.borrow().is_empty());
}

#[test]
fn a_cancelled_post_logs_its_end_before_its_streams() {
    let scene = open(REIGN);
    scene.stream(REMOTE, &Refusals::default());
    let Scene {
        cluster, service, ..
    } = scene;
    drop(service);
    let ends = cluster.notices(c"LogRouterTerminated");
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].fault, Some(Fault::CANCELLED));
    assert_eq!(cluster.notices(c"LogRouterPeekStreamEnd").len(), 1);
}

#[test]
fn a_failing_call_ends_the_post_with_its_fault() {
    let scene = open(REIGN);
    scene.stream(REMOTE, &Refusals::default());
    scene.pop(FOREIGN, Version(110), &Rc::default());
    assert_eq!(
        scene.service.promised().outcome(),
        Some(Err(Fault::INTERNAL))
    );
    assert!(scene.departures().is_empty());
    assert_eq!(scene.router.status().streams, 0);
}

#[test]
fn a_crew_keeps_only_unfinished_members_and_stops_at_the_first_failure() {
    let crew = Crew::default();
    let promises: Vec<Promise<()>> = (0..3).map(|_| Promise::default()).collect();
    promises
        .iter()
        .for_each(|promise| crew.enlist(promise.promised()));
    crew.enlist(std::future::ready(Ok(())));
    assert_eq!(crew.size(), 3);
    promises[1].settle(Ok(()));
    assert_eq!(crew.size(), 2);
    assert_eq!(crew.failure().outcome(), None);
    let broken = Fault::genuine(END_OF_STREAM);
    promises[0].settle(Err(broken));
    assert_eq!(crew.size(), 0);
    assert_eq!(crew.failure().outcome(), Some(Err(broken)));
}

struct Farewell {
    number: usize,
    heard: Log<usize>,
}

impl Drop for Farewell {
    fn drop(&mut self) {
        self.heard.borrow_mut().push(self.number);
    }
}

#[test]
fn a_crew_dismisses_its_members_in_the_order_they_joined() {
    let joined: Vec<usize> = (0..20).collect();
    let staffed = |heard: &Log<usize>| {
        let crew = Crew::default();
        joined.iter().for_each(|number| {
            let farewell = Farewell {
                number: *number,
                heard: heard.clone(),
            };
            crew.enlist(async move {
                let _farewell = farewell;
                std::future::pending().await
            });
        });
        crew
    };
    let heard = Log::default();
    drop(staffed(&heard));
    assert_eq!(*heard.borrow(), joined);
    let heard = Log::default();
    let crew = staffed(&heard);
    crew.enlist(std::future::ready(Err(Fault::CANCELLED)));
    assert_eq!(*heard.borrow(), joined);
}

#[test]
fn a_panicking_member_fails_its_crew() {
    let crew = Crew::default();
    crew.enlist(async { panic!("a member may not panic") });
    assert_eq!(crew.failure().outcome(), Some(Err(Fault::INTERNAL)));
}
