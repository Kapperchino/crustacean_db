mod council;

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
    sync::atomic::{AtomicUsize, Ordering},
};

use bytes::Bytes;
use council::{
    Chronicle, Council, contents, employ,
    post::{
        COORDINATORS, Premises, Service,
        town::{Mood, Town, for_each_seed},
    },
};
use crustacean_configuration::{
    archive::Enrolment,
    broadcaster::{Broadcaster, Electorate, Feed},
    enrolment::{BroadcastRequest, Readiness, Registration},
    follower::{Contents, FollowerRequest, Snapshot, Standing, Wanted},
    key::ConfigKey,
    ledger::Report,
    mutation::{Change, Changes, Knob, Mutation, Versioned},
    newsroom::{Client, Newsroom, Predecessors, Push, Role, Subscription},
    paxos::Pace,
    simple::{Feat, Source},
};
use crustacean_coordination::identity::Identity;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    promise::{Promise, Promised},
    tasks::TaskId,
};
use futures::future::pending;

const FORMER: u64 = COORDINATORS + 1;
const BROKEN: ErrorCode = ErrorCode::BROKEN_PROMISE;
const UNPARSABLE: Fault = Fault::genuine(ErrorCode::CONNECTION_STRING_INVALID);
const UNREST: f64 = 100.0;
const PACE: Pace = Pace {
    polling: 0.5,
    compaction: Some(5.0),
};

#[derive(Clone)]
struct Headquarters {
    town: Town,
    former: Former,
}

#[derive(Clone)]
enum Former {
    Nobody,
    Unreadable,
    Known(Council),
}

struct Worker {
    town: Town,
    classes: BTreeSet<Bytes>,
    knobs: RefCell<BTreeMap<ConfigKey, Knob>>,
    seen: Cell<Version>,
    postbox: Cell<f64>,
    life: RefCell<Promise<()>>,
}

impl Worker {
    fn hired(town: &Town, classes: &[&'static str]) -> Rc<Self> {
        Rc::new(Self {
            town: town.clone(),
            classes: classes
                .iter()
                .map(|class| Bytes::from_static(class.as_bytes()))
                .collect(),
            knobs: RefCell::default(),
            seen: Cell::default(),
            postbox: Cell::default(),
            life: RefCell::default(),
        })
    }

    fn receive(self: &Rc<Self>, news: impl FnOnce(&Self) + 'static) -> Operation<()> {
        let now = self.town.now();
        let arrival = self.postbox.get().max(now) + self.town.uniform() * 0.2 + 0.001;
        self.postbox.set(arrival);
        let life = self.life.borrow().promised();
        let (worker, travel) = (self.clone(), self.town.wait(arrival - now));
        Box::pin(async move {
            travel.await?;
            match life.outcome() {
                Some(_) => pending().await,
                None => {
                    news(&worker);
                    Ok(())
                }
            }
        })
    }

    fn expected(&self, truth: &Snapshot) -> BTreeMap<ConfigKey, Knob> {
        let knobs = truth.0.iter();
        knobs
            .filter(|(key, _)| {
                key.class
                    .as_ref()
                    .is_none_or(|class| self.classes.contains(class))
            })
            .map(|(key, knob)| (key.clone(), knob.clone()))
            .collect()
    }
}

struct Correspondent {
    place: usize,
    worker: Rc<Worker>,
    seat: Option<(Council, usize)>,
    life: Promised<()>,
}

async fn patient<A>(answer: Operation<A>) -> Result<A, Fault> {
    match answer.await {
        Err(fault) if fault.code == BROKEN => pending().await,
        outcome => outcome,
    }
}

impl Correspondent {
    fn seat(&self) -> &(Council, usize) {
        self.seat.as_ref().expect("only coordinators are asked")
    }
}

impl Client for Correspondent {
    fn address(&self) -> Bytes {
        Bytes::from(self.place.to_string())
    }

    fn registration(&self) -> Operation<Registration> {
        let (council, member) = self.seat();
        Box::pin(patient(council.deliver(*member, |node| {
            node.broadcast((), BroadcastRequest::Registered)
        })))
    }

    fn prepare(&self, readiness: &Readiness) -> Operation<()> {
        let readiness = readiness.clone();
        let (council, member) = self.seat();
        Box::pin(patient(council.deliver(*member, |node| {
            node.broadcast(readiness, BroadcastRequest::Ready)
        })))
    }

    fn replace(&self, snapshot: &Snapshot, version: Version) -> Operation<()> {
        let snapshot = snapshot.clone();
        self.worker.receive(move |worker| {
            *worker.knobs.borrow_mut() = snapshot.0;
            worker.seen.set(worker.seen.get().max(version));
        })
    }

    fn extend(&self, changes: &[Versioned<Mutation>], latest: Version) -> Operation<()> {
        let changes = changes.to_vec();
        self.worker.receive(move |worker| {
            let mut knobs = worker.knobs.borrow_mut();
            changes.into_iter().for_each(|entry| {
                let Mutation { key, change, .. } = entry.content;
                match change {
                    Change::Set(knob) => knobs.insert(key, knob),
                    Change::Clear => knobs.remove(&key),
                };
            });
            worker.seen.set(latest);
        })
    }

    fn death(&self) -> Operation<()> {
        Box::pin(self.life.clone())
    }
}

impl Newsroom for Headquarters {
    type Host = Town;
    type Client = Correspondent;
    type Followers = Council;
    type Source = Lone;

    fn host(&self) -> &Town {
        &self.town
    }

    fn count(&self, _: Push) {}

    fn fresh_identity(&self) -> Identity {
        self.town.fresh_identity()
    }

    fn previous_coordinators(&self) -> Operation<Option<Predecessors>> {
        let predecessors = match self.former {
            Former::Nobody => None,
            Former::Unreadable | Former::Known(_) => Some(Predecessors {
                connection: Bytes::from_static(b"former"),
                coordinators: FORMER,
            }),
        };
        let travel = self.town.wait_up_to(1.0);
        Box::pin(async move { travel.await.map(|()| predecessors) })
    }

    fn followers_of(&self, connection: &Bytes) -> Result<Council, Fault> {
        assert_eq!(connection, "former");
        match &self.former {
            Former::Nobody | Former::Unreadable => Err(UNPARSABLE),
            Former::Known(former) => Ok(former.clone()),
        }
    }
}

struct Lone(Council);

impl Source for Lone {
    type Host = Town;

    fn host(&self) -> &Town {
        &self.0.town
    }

    fn address(&self) -> Bytes {
        Bytes::from_static(b"0")
    }

    fn standing(&self) -> Operation<Standing> {
        self.0
            .deliver(0, |node| node.follow((), FollowerRequest::Standing))
    }

    fn compact(&self, version: Version) -> Operation<()> {
        self.0.deliver(0, move |node| node.compact(version))
    }

    fn changes(&self, wanted: Wanted) -> Operation<Changes> {
        self.0
            .deliver(0, move |node| node.follow(wanted, FollowerRequest::Changes))
    }

    fn contents(&self, until: Version) -> Operation<Contents> {
        self.0.deliver(0, move |node| {
            node.follow(until.0, FollowerRequest::Contents)
        })
    }

    fn count(&self, _: Feat) {}
}

#[derive(Clone)]
struct Agency {
    council: Council,
    staff: Rc<[Rc<Worker>]>,
    broadcaster: Rc<RefCell<Broadcaster<Headquarters>>>,
}

fn opened(
    council: &Council,
    former: Former,
    feed: Feed<Headquarters>,
) -> Broadcaster<Headquarters> {
    let headquarters = Headquarters {
        town: council.town.clone(),
        former,
    };
    let electorate = Electorate {
        members: council.nodes.len(),
        coordinators: council.coordinators,
        pace: PACE,
    };
    Broadcaster::new(headquarters, feed, electorate)
}

impl Agency {
    fn founded(council: &Council, former: Former, feed: Feed<Headquarters>) -> Self {
        let broadcaster = opened(council, former, feed);
        let staff = (0..council.nodes.len() + 3)
            .map(|place| Worker::hired(&council.town, [&["rack"][..], &["zone"], &[]][place % 3]))
            .collect();
        let agency = Self {
            council: council.clone(),
            staff,
            broadcaster: Rc::new(RefCell::new(broadcaster)),
        };
        agency.register_all();
        agency
    }

    fn register_all(&self) {
        (0..self.staff.len()).for_each(|place| self.register(place));
    }

    fn register(&self, place: usize) {
        let worker = &self.staff[place];
        let seat = (place < self.council.nodes.len()).then(|| (self.council.clone(), place));
        let role = match seat {
            Some(_) => Role::Coordinator,
            None => Role::Worker,
        };
        let details = Subscription {
            identity: worker.town.fresh_identity(),
            classes: worker.classes.clone(),
            seen: worker.seen.get(),
            role,
        };
        let correspondent = Correspondent {
            place,
            worker: worker.clone(),
            seat,
            life: worker.life.borrow().promised(),
        };
        let registering = self.broadcaster.borrow().register(correspondent, details);
        TaskId::detach(Box::pin(async move {
            registering.await.expect("a client is always welcome");
        }));
    }

    fn bury(&self, place: usize) {
        let worker = &self.staff[place];
        let life = worker.life.take();
        worker
            .town
            .later(worker.town.uniform(), move || life.settle(Ok(())));
        worker.knobs.borrow_mut().clear();
        worker.seen.set(Version(0));
    }

    fn restart_node(&self, member: usize) {
        self.bury(member);
        self.register(member);
    }

    fn converges_on(&self, truth: &(Version, Snapshot), seed: u64) {
        let Report {
            snapshot, latest, ..
        } = self.broadcaster.borrow().report();
        assert_eq!((latest, &snapshot), (truth.0, &truth.1), "seed {seed}");
        self.staff.iter().enumerate().for_each(|(place, worker)| {
            assert_eq!(
                *worker.knobs.borrow(),
                worker.expected(&truth.1),
                "seed {seed} worker {place}"
            );
        });
    }
}

fn check_council(seed: u64) -> usize {
    let town = Town::founded(seed, Mood::Mischievous);
    let members = [3, 5][seed as usize % 2];
    let council = Council::founded(&town, members, Service::Whole, COORDINATORS);
    let agency = Agency::founded(&council, Former::Nobody, Feed::Quorum(council.clone()));
    let chronicle = Rc::new(Chronicle::default());
    let returning = agency.clone();
    council.disturb(UNREST, move |member| returning.restart_node(member));
    employ(&council, &chronicle, 3, UNREST);
    town.live_until(UNREST + 60.0);
    agency.register_all();
    town.live_until(town.now() + 10.0);
    employ(&council, &chronicle, 1, town.now() + 1.0);
    town.live_until(town.now() + 60.0);
    let truth = contents(&council, 0);
    let acknowledged = chronicle.acknowledged.borrow();
    let last = acknowledged.last_key_value().map(|(version, _)| *version);
    assert!(Some(truth.0) >= last, "seed {seed} loses {last:?}");
    let Report { changes, .. } = agency.broadcaster.borrow().report();
    changes.mutations.iter().for_each(|entry| {
        let text = match &entry.content.change {
            Change::Set(knob) => &knob.text,
            Change::Clear => &Bytes::new(),
        };
        let known = acknowledged.get(&entry.version);
        assert!(known.is_none_or(|known| known == text), "seed {seed}");
    });
    agency.converges_on(&truth, seed);
    acknowledged.len()
}

#[test]
fn every_worker_learns_every_commit_despite_restarts() {
    let commits = AtomicUsize::new(0);
    for_each_seed(1..=150, |seed| {
        commits.fetch_add(check_council(seed), Ordering::Relaxed);
    });
    let commits = commits.into_inner();
    assert!(commits > 1500, "only {commits} commits");
}

fn check_succession(seed: u64) {
    let town = Town::founded(seed, Mood::Mischievous);
    let former = Council::founded(&town, 3, Service::Whole, FORMER);
    former.admit_all();
    let chronicle = Rc::new(Chronicle::default());
    employ(&former, &chronicle, 2, 40.0);
    town.live_until(60.0);
    let locks: Vec<Promised<()>> = former
        .nodes
        .iter()
        .take(former.majority())
        .map(|node| node.follow(former.coordinators, FollowerRequest::Lock))
        .collect();
    town.live_until(65.0);
    locks
        .iter()
        .for_each(|lock| assert_eq!(lock.outcome(), Some(Ok(())), "seed {seed}"));
    let council = Council::founded(&town, 5, Service::Whole, COORDINATORS);
    let feed = Feed::Quorum(council.clone());
    let agency = Agency::founded(&council, Former::Known(former.clone()), feed);
    town.live_until(100.0);
    let inherited = contents(&council, 0);
    let last = chronicle
        .acknowledged
        .borrow()
        .last_key_value()
        .map(|(version, _)| *version);
    assert!(Some(inherited.0) >= last, "seed {seed} forgets {last:?}");
    agency.converges_on(&inherited, seed);
    let chronicle = Rc::new(Chronicle::default());
    employ(&council, &chronicle, 1, town.now() + 5.0);
    town.live_until(town.now() + 40.0);
    assert!(!chronicle.acknowledged.borrow().is_empty(), "seed {seed}");
    agency.converges_on(&contents(&council, 0), seed);
}

#[test]
fn new_coordinators_inherit_the_configuration_of_the_former_ones() {
    for_each_seed(1..=100, check_succession);
}

fn check_repeated_handover(seed: u64) {
    let town = Town::founded(seed, Mood::Mischievous);
    let former = Council::founded(&town, 3, Service::Whole, FORMER);
    former.admit_all();
    employ(&former, &Rc::default(), 1, 20.0);
    town.live_until(40.0);
    let council = Council::founded(&town, 3, Service::Whole, COORDINATORS);
    let handover = || {
        let feed = Feed::Quorum(council.clone());
        Agency::founded(&council, Former::Known(former.clone()), feed)
    };
    let first = handover();
    town.live_until(80.0);
    drop(first);
    council.nodes[0].close();
    let chronicle = Rc::new(Chronicle::default());
    employ(&council, &chronicle, 1, 100.0);
    town.live_until(120.0);
    council.nodes[0].open();
    council.nodes[2].lose_everything();
    let agency = handover();
    town.live_until(180.0);
    let acknowledged = chronicle.acknowledged.borrow();
    let last = acknowledged.last_key_value().map(|(version, _)| *version);
    assert!(last.is_some(), "seed {seed} commits nothing");
    let truth = contents(&council, 0);
    assert!(Some(truth.0) >= last, "seed {seed} loses {last:?}");
    agency.converges_on(&truth, seed);
}

#[test]
fn commits_of_the_new_coordinators_survive_a_repeated_handover() {
    for_each_seed(1..=100, check_repeated_handover);
}

#[test]
fn unparsable_former_coordinators_stall_only_the_admission_of_nodes() {
    let town = Town::founded(7, Mood::Calm);
    let council = Council::founded(&town, 3, Service::Whole, COORDINATORS);
    let feed = Feed::Quorum(council.clone());
    let agency = Agency::founded(&council, Former::Unreadable, feed);
    town.live_until(60.0);
    council.nodes.iter().for_each(|node| {
        let standing = node.follow((), FollowerRequest::Standing);
        town.live_until(town.now() + 5.0);
        let enrolment = standing
            .outcome()
            .map(|standing| standing.map(|standing| standing.enrolment));
        assert_eq!(enrolment, Some(Ok(Enrolment::Unregistered)));
    });
    let repaired = Agency::founded(&council, Former::Nobody, Feed::Quorum(council.clone()));
    drop(agency);
    let chronicle = Rc::new(Chronicle::default());
    employ(&council, &chronicle, 1, town.now() + 20.0);
    town.live_until(town.now() + 60.0);
    assert!(!chronicle.acknowledged.borrow().is_empty());
    repaired.converges_on(&contents(&council, 0), 7);
}

#[test]
fn a_single_node_feeds_every_worker() {
    for_each_seed(1..=50, |seed| {
        let town = Town::founded(seed, Mood::Mischievous);
        let council = Council::founded(&town, 1, Service::Whole, 0);
        let agency = Agency::founded(
            &council,
            Former::Nobody,
            Feed::Single(Lone(council.clone())),
        );
        let chronicle = Rc::new(Chronicle::default());
        employ(&council, &chronicle, 2, 40.0);
        town.live_until(80.0);
        assert!(!chronicle.acknowledged.borrow().is_empty());
        agency.converges_on(&contents(&council, 0), seed);
    });
}

#[test]
fn a_closed_broadcaster_leaves_nothing_behind() {
    let town = Town::founded(3, Mood::Calm);
    let council = Council::founded(&town, 3, Service::Whole, COORDINATORS);
    let agency = Agency::founded(&council, Former::Nobody, Feed::Quorum(council.clone()));
    town.live_until(20.0);
    let worker = Rc::downgrade(&agency.staff[4]);
    council.nodes.iter().for_each(Premises::close);
    drop(agency);
    town.live_until(40.0);
    assert!(worker.upgrade().is_none());
}
