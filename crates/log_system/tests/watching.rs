mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    rc::Rc,
};

use bench::Bench;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_log_system::{
    catching_up::{Laggards, track_recovery},
    contact::{Correspondent, answered},
    delivery::{
        Audience, Connection, LocalSet, Parcel, Push, Speed, Tally, Tolerance, measure,
        sample_connection,
    },
    history::Uid,
    liveness::{Assembly, Majority, confirm},
    popped::popped_transaction_state,
    rejoining::{Joiner, Reunion, welcome_back},
    vigilance::{Duty, Garrison, Muster, Post, Presence, Watched, report_loss, track_failures},
};
use crustacean_runtime::{
    eventual::{Eventual, Settler},
    fault::Fault,
    host::Operation,
};
use futures::{FutureExt, future::pending};

const LOST: Fault = Fault::ABANDONED;
const STOPPED: Fault = Fault::genuine(ErrorCode::TLOG_STOPPED);

fn soon<T: 'static>(outcome: Result<T, Fault>) -> Operation<T> {
    futures::future::ready(outcome).boxed_local()
}

fn heard<T: Clone + 'static>(settler: &Settler<T>) -> Operation<T> {
    settler.eventual().into_future().boxed_local()
}

fn run(work: impl Future<Output = Result<(), Fault>> + 'static) -> Eventual<()> {
    Eventual::launch(work)
}

#[derive(Clone, Default)]
struct Pen {
    replies: Rc<RefCell<VecDeque<Settler<u32>>>>,
    changes: Rc<RefCell<VecDeque<Settler<()>>>>,
}

impl Correspondent for Pen {
    type Reply = u32;

    fn ask(&self) -> Operation<u32> {
        let settler = Settler::default();
        self.replies.borrow_mut().push_back(settler.clone());
        heard(&settler)
    }

    fn change(&self) -> Operation<()> {
        let settler = Settler::default();
        self.changes.borrow_mut().push_back(settler.clone());
        heard(&settler)
    }
}

#[test]
fn a_question_is_repeated_when_the_server_changes() {
    let pen = Pen::default();
    let friend = pen.clone();
    let answer = Eventual::launch(async move { answered(&friend).await });
    let change = pen.changes.borrow()[0].clone();
    change.settle(Ok(()));
    let replies: Vec<Settler<u32>> = pen.replies.borrow().iter().cloned().collect();
    assert_eq!(replies.len(), 2);
    replies[0].settle(Ok(1));
    assert!(!answer.is_settled());
    replies[1].settle(Ok(2));
    assert_eq!(answer.outcome(), Some(&Ok(2)));
}

#[derive(Clone)]
struct Hall {
    members: Vec<Option<Settler<()>>>,
    enough: usize,
    asked: Rc<Cell<usize>>,
}

impl Hall {
    fn of(present: &[bool], enough: usize) -> Self {
        let members = present.iter().map(|here| here.then(Settler::default));
        Self {
            members: members.collect(),
            enough,
            asked: Rc::default(),
        }
    }

    fn answer(&self, member: usize, outcome: Result<(), Fault>) {
        let member = self.members[member].as_ref();
        member.expect("the member is present").settle(outcome);
    }
}

impl Assembly for Hall {
    fn calls(&self) -> Vec<Option<Operation<()>>> {
        let members = self.members.iter();
        members.map(|member| member.as_ref().map(heard)).collect()
    }

    fn suffices(&self, present: &[usize]) -> bool {
        self.asked.set(self.asked.get() + 1);
        present.len() >= self.enough
    }
}

const PAIRS: Majority = Majority {
    replication: 2,
    anti_quorum: 0,
};

#[test]
fn an_epoch_is_live_once_enough_servers_say_so() {
    let hall = Hall::of(&[true, false, true, true], 3);
    let confirmed = run(confirm(hall.clone(), PAIRS));
    hall.answer(0, Ok(()));
    assert_eq!(hall.asked.get(), 0);
    hall.answer(3, Ok(()));
    assert_eq!(hall.asked.get(), 1);
    assert!(!confirmed.is_settled());
    hall.answer(2, Ok(()));
    assert_eq!(hall.asked.get(), 2);
    assert_eq!(confirmed.outcome(), Some(&Ok(())));
}

#[test]
fn a_server_that_stopped_before_the_majority_fails_the_check() {
    let hall = Hall::of(&[true, true, true], 3);
    let confirmed = run(confirm(hall.clone(), PAIRS));
    hall.answer(1, Err(STOPPED));
    assert_eq!(confirmed.outcome(), Some(&Err(STOPPED)));
}

#[test]
fn a_server_that_stopped_after_the_majority_leaves_the_question_open() {
    let hall = Hall::of(&[true, true, true], 3);
    let confirmed = run(confirm(hall.clone(), PAIRS));
    hall.answer(0, Ok(()));
    hall.answer(1, Ok(()));
    hall.answer(2, Err(STOPPED));
    assert_eq!(hall.asked.get(), 2);
    assert!(!confirmed.is_settled());
}

#[test]
fn an_impossible_majority_is_a_contradiction() {
    let majority = Majority {
        replication: 2,
        anti_quorum: 2,
    };
    let confirmed = run(confirm(Hall::of(&[true, false], 1), majority));
    assert_eq!(confirmed.outcome(), Some(&Err(Fault::INTERNAL)));
}

fn popping(bench: &Bench, servers: &[&[Settler<Version>]]) -> Eventual<Version> {
    let generations = servers.iter().map(|servers| {
        let servers = servers.iter().map(Settler::eventual);
        servers.collect()
    });
    let (host, generations) = (bench.clone(), generations.collect());
    Eventual::launch(async move { popped_transaction_state(&host, generations, 5.0).await })
}

#[test]
fn the_latest_popped_version_needs_one_answer_of_each_generation() {
    let bench = Bench::default();
    let servers: Vec<Settler<Version>> = (0..3).map(|_| Settler::default()).collect();
    let popped = popping(&bench, &[&servers[..2], &servers[2..]]);
    servers[1].settle(Ok(Version(40)));
    assert!(!popped.is_settled());
    servers[2].settle(Ok(Version(70)));
    assert_eq!(popped.outcome(), Some(&Ok(Version(70))));
    assert!(bench.kinds().is_empty());
}

#[test]
fn a_late_popped_version_is_done_without() {
    let bench = Bench::default();
    let servers: Vec<Settler<Version>> = (0..2).map(|_| Settler::default()).collect();
    let popped = popping(&bench, &[&servers[..1], &servers[1..]]);
    servers[0].settle(Ok(Version(-3)));
    bench.pass_time();
    assert_eq!(popped.outcome(), Some(&Ok(Version(1))));
    assert_eq!(bench.kinds(), ["PoppedTxsNotReady"]);
}

#[derive(Clone, Default)]
struct Reception {
    bench: Bench,
    joiners: Rc<RefCell<VecDeque<Uid>>>,
    waiting: Rc<RefCell<Option<Settler<()>>>>,
    seen: Rc<RefCell<Vec<Option<usize>>>>,
}

impl Reception {
    fn arrive(&self, id: Uid) {
        self.joiners.borrow_mut().push_back(id);
        let waiting = self.waiting.take();
        waiting.expect("the reception is open").settle(Ok(()));
    }
}

impl Reunion for Reception {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn members(&self) -> Vec<Uid> {
        vec![Uid([1, 0]), Uid([2, 0]), Uid([3, 0])]
    }

    fn joiner(&self) -> Operation<Joiner> {
        let settler = Settler::default();
        self.waiting.replace(Some(settler.clone()));
        let joiners = self.joiners.clone();
        async move {
            settler.eventual().await?;
            let id = joiners.borrow_mut().pop_front();
            Ok(Joiner {
                id: id.expect("somebody arrived"),
                address: "1.2.3.4:5".to_owned(),
            })
        }
        .boxed_local()
    }

    fn welcome(&self, place: usize) {
        self.seen.borrow_mut().push(Some(place));
    }

    fn turn_away(&self) {
        self.seen.borrow_mut().push(None);
    }
}

#[test]
fn members_are_welcomed_strangers_turned_away_and_absentees_named_once() {
    let reception = Reception::default();
    let reunion = run(welcome_back(reception.clone(), 60.0));
    reception.arrive(Uid([2, 0]));
    reception.arrive(Uid([9, 9]));
    reception.bench.clock.set(7.0);
    assert_eq!(reception.bench.pass_time(), 1);
    reception.arrive(Uid([1, 0]));
    assert_eq!(reception.bench.pass_time(), 0);
    assert!(!reunion.is_settled());
    assert_eq!(*reception.seen.borrow(), [Some(1), None, Some(0)]);
    let expected = [
        "TLogJoinedMe",
        "TLogJoinedMeUnknown",
        "TLogRejoinSlow",
        "TLogRejoinSlow",
        "TLogJoinedMe",
    ];
    assert_eq!(reception.bench.kinds(), expected);
}

#[derive(Clone, Default)]
struct Convoy {
    bench: Bench,
    recovered: Rc<RefCell<Vec<Version>>>,
    asked: Rc<RefCell<Vec<Settler<Version>>>>,
    rounds: Rc<RefCell<Vec<Rc<()>>>>,
}

impl Laggards for Convoy {
    type Host = Bench;
    type Round = Rc<()>;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn servers(&self) -> Vec<Uid> {
        vec![Uid([1, 0]), Uid([2, 0])]
    }

    fn recovered(&self) -> Version {
        self.recovered
            .borrow()
            .last()
            .copied()
            .unwrap_or(Version(-1))
    }

    fn open_round(&self, _recovered: Version) -> Rc<()> {
        let round = Rc::new(());
        self.rounds.borrow_mut().push(round.clone());
        round
    }

    fn ask(&self, _round: &Rc<()>, _server: usize) -> Operation<Version> {
        let settler = Settler::default();
        self.asked.borrow_mut().push(settler.clone());
        heard(&settler)
    }

    fn publish(&self, recovered: Version) {
        self.recovered.borrow_mut().push(recovered);
    }
}

#[test]
fn the_slowest_server_sets_the_recovered_version_of_each_round() {
    let convoy = Convoy::default();
    let tracking = run(track_recovery(convoy.clone()));
    let answer = |place: usize, version| {
        let asked = convoy.asked.borrow()[place].clone();
        asked.settle(Ok(Version(version)));
    };
    assert_eq!(Rc::strong_count(&convoy.rounds.borrow()[0]), 1);
    answer(0, 90);
    assert!(convoy.recovered.borrow().is_empty());
    answer(1, 30);
    assert_eq!(*convoy.recovered.borrow(), [Version(30)]);
    assert_eq!(convoy.asked.borrow().len(), 4);
    convoy.asked.borrow()[2].clone().settle(Err(LOST));
    assert_eq!(tracking.outcome(), Some(&Err(LOST)));
}

#[derive(Clone)]
struct Lamp {
    presences: Rc<RefCell<VecDeque<Presence>>>,
    changes: Rc<RefCell<VecDeque<Settler<()>>>>,
    acts: Rc<RefCell<Vec<&'static str>>>,
}

struct Tracking(Rc<RefCell<Vec<&'static str>>>);

impl Drop for Tracking {
    fn drop(&mut self) {
        self.0.borrow_mut().push("released");
    }
}

impl Watched for Lamp {
    fn presence(&self) -> Presence {
        let next = self.presences.borrow_mut().pop_front();
        next.expect("each look was foreseen")
    }

    fn track(&self) -> Operation<()> {
        self.acts.borrow_mut().push("tracked");
        let tracking = Tracking(self.acts.clone());
        async move {
            let _tracking = tracking;
            pending().await
        }
        .boxed_local()
    }

    fn give_up(&self) {
        self.acts.borrow_mut().push("given up");
    }

    fn change(&self) -> Operation<()> {
        let settler = Settler::default();
        self.changes.borrow_mut().push_back(settler.clone());
        heard(&settler)
    }
}

#[test]
fn a_new_interface_is_tracked_before_the_old_one_is_released() {
    use Presence::{Absent, Present};
    let lamp = Lamp {
        presences: Rc::new(RefCell::new([Absent, Present, Present, Absent].into())),
        changes: Rc::default(),
        acts: Rc::default(),
    };
    let tracking = run(track_failures(lamp.clone()));
    (0..3).for_each(|_| {
        let change = lamp.changes.borrow_mut().pop_front();
        change.expect("a change is awaited").settle(Ok(()));
    });
    let expected = ["given up", "tracked", "tracked", "released", "given up"];
    assert_eq!(*lamp.acts.borrow(), expected);
    drop(tracking);
}

#[derive(Clone, Default)]
struct Fort {
    posts: Vec<Post>,
    signals: Rc<RefCell<BTreeMap<usize, Settler<()>>>>,
    musters: Rc<Cell<usize>>,
}

const REORGANISED: usize = 100;

impl Fort {
    fn signal(&self, place: usize) -> Operation<()> {
        let settler = Settler::default();
        self.signals.borrow_mut().insert(place, settler.clone());
        heard(&settler)
    }

    fn settle(&self, place: usize) {
        let settler = self.signals.borrow()[&place].clone();
        settler.settle(Ok(()));
    }
}

impl Muster for Fort {
    fn posts(&self) -> &[Post] {
        &self.posts
    }

    fn loss(&self, post: usize) -> Operation<()> {
        self.signal(post)
    }

    fn occupation(&self, post: usize) -> Operation<()> {
        self.signal(post)
    }
}

impl Garrison for Fort {
    type Muster = Self;

    fn muster(&self) -> Self {
        self.musters.set(self.musters.get() + 1);
        self.clone()
    }

    fn reorganisation(&self) -> Vec<Operation<()>> {
        vec![self.signal(REORGANISED)]
    }
}

fn fort() -> Fort {
    let post = |duty, presence| Post { duty, presence };
    Fort {
        posts: vec![
            post(Duty::Log, Presence::Present),
            post(Duty::Log, Presence::Absent),
            post(Duty::Backup, Presence::Present),
        ],
        ..Fort::default()
    }
}

#[test]
fn a_loss_is_reported_by_duty_and_changes_start_a_new_watch() {
    let code = |place: usize| {
        let fort = fort();
        let watching = run(report_loss(fort.clone()));
        fort.settle(1);
        fort.settle(REORGANISED);
        assert_eq!(fort.musters.get(), 3);
        fort.settle(place);
        watching.outcome().copied()
    };
    assert_eq!(code(0), Some(Err(Fault::genuine(ErrorCode(1205)))));
    assert_eq!(code(2), Some(Err(Fault::genuine(ErrorCode(1212)))));
}

#[test]
fn a_system_without_present_logs_cannot_be_watched() {
    let mut fort = fort();
    fort.posts.remove(0);
    let watching = run(report_loss(fort));
    assert_eq!(watching.outcome(), Some(&Err(Fault::INTERNAL)));
}

#[test]
fn everyone_gets_the_same_previous_version() {
    let sets = [LocalSet { servers: 2 }, LocalSet { servers: 1 }];
    let parcels = Audience::Everyone(Version(5)).parcels(&sets);
    let parcel = Parcel {
        previous: Version(5),
        places: Vec::new(),
    };
    assert_eq!(parcels, vec![Some(parcel); 3]);
}

#[test]
fn chosen_servers_learn_who_else_of_their_set_was_chosen() {
    let sets = [LocalSet { servers: 3 }, LocalSet { servers: 2 }];
    let versions = [(0, 10), (2, 12), (4, 14)];
    let versions = versions.map(|(place, version)| (place, Version(version)));
    let parcels = Audience::Chosen(versions.into()).parcels(&sets);
    let parcel = |previous, places: &[u16]| {
        Some(Parcel {
            previous: Version(previous),
            places: places.to_vec(),
        })
    };
    let expected = [
        parcel(10, &[0, 2]),
        None,
        parcel(12, &[0, 2]),
        None,
        parcel(14, &[4]),
    ];
    assert_eq!(parcels, expected);
}

#[derive(Clone)]
struct Wire {
    bench: Bench,
    latency: f64,
    last_reset: f64,
    tally: Tally,
    acts: Rc<RefCell<Vec<String>>>,
}

impl Wire {
    fn slow(latency: f64, last_reset: f64) -> Self {
        Self {
            bench: Bench::default(),
            latency,
            last_reset,
            tally: Tally::default(),
            acts: Rc::default(),
        }
    }

    fn act(&self, act: impl Into<String>) {
        self.acts.borrow_mut().push(act.into());
    }
}

impl Connection for Wire {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn last_reset(&self) -> f64 {
        self.last_reset
    }

    fn begin_sampling_when_idle(&self) {
        self.act("sampling");
    }

    fn count(&self, speed: Speed) {
        self.act(format!("{speed:?}"));
    }

    fn clear(&self) {
        self.act("cleared");
    }

    fn tally(&self) -> Tally {
        self.tally
    }

    fn peer(&self) -> String {
        "peer".to_owned()
    }

    fn reset(&self) {
        self.act("reset");
    }
}

impl Push for Wire {
    fn acknowledgement(&self) -> Operation<Version> {
        self.bench.clock.set(self.latency);
        soon(Ok(Version(8)))
    }

    fn sample(&self, seconds: f64) {
        self.act(format!("{seconds}s"));
    }
}

const TOLERANCE: Tolerance = Tolerance {
    longest_latency: 0.5,
    pause_between_resets: 10.0,
    sampling: 10.0,
    slow_replies: 2.0,
    slow_ratio: 0.5,
};

#[test]
fn only_slow_replies_long_after_a_reset_start_the_sampling() {
    let acts = |wire: Wire| {
        let version = measure(wire.clone(), TOLERANCE).now_or_never();
        assert_eq!(version, Some(Ok(Version(8))));
        wire.acts.take()
    };
    assert_eq!(acts(Wire::slow(1.0, -20.0)), ["sampling", "Slow", "1s"]);
    assert_eq!(acts(Wire::slow(0.25, -20.0)), ["Fast", "0.25s"]);
    assert_eq!(acts(Wire::slow(1.0, 0.0)), ["1s"]);
}

#[test]
fn a_mostly_slow_connection_is_reset() {
    let acts = |slow, fast| {
        let wire = Wire {
            tally: Tally { slow, fast },
            ..Wire::slow(0.0, 0.0)
        };
        let sampling = run(sample_connection(wire.clone(), TOLERANCE));
        assert_eq!(wire.acts.borrow().len(), 1);
        wire.bench.pass_time();
        assert_eq!(sampling.outcome(), Some(&Ok(())));
        wire.acts.take()
    };
    assert_eq!(acts(2, 2), ["cleared", "reset"]);
    assert_eq!(acts(2, 3), ["cleared"]);
    assert_eq!(acts(1, 0), ["cleared"]);
    assert_eq!(acts(0, 0), ["cleared"]);
}
