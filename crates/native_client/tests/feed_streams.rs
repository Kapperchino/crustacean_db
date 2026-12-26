use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_native_client::{
    feed::{
        follow::{Follow, follow},
        overlap::{Bounds, Overlap, find_overlapping},
        pop::{Popping, pop},
        progress::{Progress, reach},
        registration::{Entry, Record, Registry, find_range, pop_by_transaction},
        relay::{Delivery, Relay, relay},
        route::Headway,
    },
    streaming::Condition,
};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const MOVED: Fault = Fault::genuine(ErrorCode::WRONG_SHARD_SERVER);
const POPPED: Fault = Fault::genuine(ErrorCode::CHANGE_FEED_POPPED);
const FINISHED: Fault = Fault::genuine(ErrorCode::END_OF_STREAM);
const FATAL: Fault = Fault::genuine(ErrorCode::NOT_COMMITTED);
const UNREGISTERED: Fault = Fault::genuine(ErrorCode::CHANGE_FEED_NOT_REGISTERED);

type Script = Rc<RefCell<VecDeque<Option<Result<(), Fault>>>>>;

#[derive(Clone)]
struct Story {
    bench: Bench,
    told: Rc<RefCell<Vec<String>>>,
    script: Script,
    deliveries: Rc<RefCell<VecDeque<Delivery>>>,
    returned: Rc<Cell<Version>>,
    begin: Version,
    seen: Version,
    places: i64,
    entry: Entry,
}

impl Story {
    fn new(script: impl IntoIterator<Item = Option<Result<(), Fault>>>) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            told: Rc::default(),
            script: Rc::new(RefCell::new(script.into_iter().collect())),
            deliveries: Rc::default(),
            returned: Rc::new(Cell::new(Version(0))),
            begin: Version(5),
            seen: Version(0),
            places: 1,
            entry: Entry::Known,
        }
    }

    fn tell(&self, step: impl Into<String>) {
        self.told.borrow_mut().push(step.into());
    }

    fn told(&self) -> String {
        self.told.borrow().join(" ")
    }

    fn scripted(&self) -> Operation<()> {
        match self.script.borrow_mut().pop_front().flatten() {
            Some(outcome) => ready(outcome).boxed_local(),
            None => pending().boxed_local(),
        }
    }

    fn done(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn outcome(&self, work: Eventual<()>, seconds: f64) -> Option<Result<(), Fault>> {
        self.bench.run_for(seconds);
        work.outcome().cloned()
    }
}

impl Hosted for Story {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Popping for Story {
    fn pop_cached(&self) {
        self.tell("cached");
    }

    fn find_range(&self) -> Operation<()> {
        self.done()
    }

    fn locate(&self) -> Operation<i64> {
        ready(Ok(self.places)).boxed_local()
    }

    fn is_everyone_reachable(&self) -> bool {
        true
    }

    fn ask(&self) -> Operation<()> {
        self.tell("ask");
        self.scripted()
    }

    fn pop_by_transaction(&self) -> Operation<()> {
        self.tell("transaction");
        self.done()
    }

    fn forget(&self) {
        self.tell("forget");
    }
}

#[test]
fn pops_fall_back_to_a_transaction() {
    let cases = [
        (Some(Ok(())), 1, "cached ask"),
        (None, 2, "cached ask transaction"),
        (Some(Err(MOVED)), 1, "cached ask forget transaction"),
        (Some(Ok(())), 3, "cached transaction"),
    ];
    for (answer, places, expected) in cases {
        let story = Story {
            places,
            ..Story::new([answer])
        };
        let work = Eventual::launch(pop(story.clone(), 5.0));
        assert_eq!(story.outcome(work, 6.0), Some(Ok(())));
        assert_eq!(story.told(), expected);
    }
    let story = Story::new([Some(Err(FATAL))]);
    let work = Eventual::launch(pop(story.clone(), 5.0));
    assert_eq!(story.outcome(work, 6.0), Some(Err(FATAL)));
}

impl Overlap for Story {
    fn locate(&self) -> Operation<i64> {
        ready(Ok(self.places)).boxed_local()
    }

    fn complain(&self) {
        self.tell("complain");
    }

    fn ask(&self) -> Operation<()> {
        self.tell("ask");
        self.scripted()
    }

    fn forget(&self) {
        self.tell("forget");
    }
}

#[test]
fn overlapping_feeds_are_asked_again_after_a_move() {
    let bounds = Bounds {
        most_places: 10,
        rest: 0.5,
    };
    let story = Story::new([Some(Err(MOVED)), Some(Ok(()))]);
    let work = Eventual::launch(find_overlapping(story.clone(), bounds));
    assert_eq!(story.outcome(work, 1.0), Some(Ok(())));
    assert_eq!(story.told(), "ask forget ask");

    let crowded = Story {
        places: 10,
        ..Story::new([])
    };
    let work = Eventual::launch(find_overlapping(crowded.clone(), bounds));
    assert_eq!(crowded.outcome(work, 1.75), None);
    assert_eq!(crowded.told(), "complain forget complain");
}

impl Registry for Story {
    fn is_cached(&self) -> bool {
        false
    }

    fn prepare(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn read_version(&self) -> Operation<i64> {
        self.returned.set(Version(self.returned.get().0 + 3));
        ready(Ok(self.returned.get().0)).boxed_local()
    }

    fn reset(&self) {
        self.tell("reset");
    }

    fn read(&self) -> Operation<()> {
        self.tell("read");
        self.done()
    }

    fn entry(&self) -> Entry {
        self.entry
    }

    fn complain(&self) {
        self.tell("complain");
    }

    fn keep(&self) -> Result<(), Fault> {
        self.tell("keep");
        Ok(())
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        ready(Err(fault)).boxed_local()
    }
}

impl Record for Story {
    fn prepare(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn read(&self) -> Operation<()> {
        self.done()
    }

    fn entry(&self) -> Entry {
        self.entry
    }

    fn popped(&self) -> Result<Version, Fault> {
        Ok(self.begin)
    }

    fn complain(&self) {
        self.tell("complain");
    }

    fn write(&self) {
        self.tell("write");
    }

    fn commit(&self) -> Operation<()> {
        self.tell("commit");
        self.scripted()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.tell("recover");
        ready(match fault == MOVED {
            true => Ok(()),
            false => Err(fault),
        })
        .boxed_local()
    }
}

#[test]
fn registrations_are_read_once_the_version_is_reached() {
    let story = Story::new([]);
    let work = Eventual::launch(find_range(story.clone(), Version(5), 0.1));
    assert_eq!(story.outcome(work, 1.0), Some(Ok(())));
    assert_eq!(story.told(), "reset read keep");

    let missing = Story {
        entry: Entry::Missing,
        ..Story::new([])
    };
    let work = Eventual::launch(find_range(missing.clone(), Version(0), 0.1));
    assert_eq!(missing.outcome(work, 1.0), Some(Err(UNREGISTERED)));
    assert_eq!(missing.told(), "read complain");
}

#[test]
fn records_are_written_only_when_they_move_forward() {
    let story = Story::new([Some(Err(MOVED)), Some(Ok(()))]);
    let work = Eventual::launch(pop_by_transaction(story.clone(), Version(6)));
    assert_eq!(story.outcome(work, 0.0), Some(Ok(())));
    assert_eq!(story.told(), "write commit recover write commit");

    let settled = Story::new([Some(Ok(()))]);
    let work = Eventual::launch(pop_by_transaction(settled.clone(), Version(5)));
    assert_eq!(settled.outcome(work, 0.0), Some(Ok(())));
    assert_eq!(settled.told(), "commit");
}

impl Follow for Story {
    fn begin(&self) -> Version {
        self.begin
    }

    fn start_over(&self) {
        self.tell("start");
    }

    fn find_range(&self) -> Operation<()> {
        self.done()
    }

    fn locate(&self) -> Operation<()> {
        self.done()
    }

    fn settle_places(&self) -> Result<usize, Fault> {
        Ok(self.places as usize)
    }

    fn replicas(&self, _place: usize) -> Vec<Condition> {
        vec![Condition::Failed, Condition::Healthy]
    }

    fn choose(&self, place: usize, replica: usize) {
        self.tell(format!("{place}:{replica}"));
    }

    fn stumble(&self) -> Option<Operation<()>> {
        None
    }

    fn await_replica(&self, _place: usize) -> Operation<()> {
        pending().boxed_local()
    }

    fn read(&self) -> Operation<()> {
        self.scripted()
    }

    fn let_go(&self) {
        self.tell("release");
    }

    fn count_fatal(&self) {
        self.tell("count");
    }

    fn end_mutations(&self, fault: Fault) {
        self.tell(format!("mutations={}", fault.code.0));
    }

    fn end_progress(&self, fault: Fault) {
        self.tell(format!("progress={}", fault.code.0));
    }

    fn fall_behind(&self) {
        self.tell("behind");
    }

    fn forget(&self) {
        self.tell("forget");
    }

    fn lament_retry(&self, _fault: Fault, headway: Headway) {
        self.tell(format!("{headway:?}"));
    }

    fn lament_end(&self, _fault: Fault) {
        self.tell("fatal");
    }
}

#[test]
fn followers_end_the_way_upstream_does() {
    let cases = [
        (
            FINISHED,
            Some(Ok(())),
            "start 0:1 behind mutations=1 progress=1062 release",
        ),
        (
            FATAL,
            Some(Ok(())),
            "start 0:1 behind fatal mutations=1020 progress=1062 release",
        ),
        (
            POPPED,
            Some(Err(POPPED)),
            "start 0:1 release count mutations=1066 progress=1066",
        ),
        (
            MOVED,
            None,
            "start 0:1 behind forget Stuck start 0:1 release progress=1062",
        ),
    ];
    for (fault, expected, told) in cases {
        let story = Story::new([Some(Err(fault))]);
        let work = Eventual::launch(follow(story.clone(), 0.01));
        assert_eq!(story.outcome(work, 1.0), expected);
        assert_eq!(story.told(), told);
    }
}

#[test]
fn cancelled_followers_tell_their_readers() {
    let story = Story::new([]);
    let work = Eventual::launch(follow(story.clone(), 0.01));
    assert!(!work.is_settled());
    work.cancel();
    assert_eq!(story.told(), "start 0:1 release progress=1062");
}

impl Relay for Story {
    fn failed(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn is_current(&self) -> bool {
        true
    }

    fn is_consumed(&self) -> bool {
        true
    }

    fn consumed(&self) -> Operation<()> {
        self.done()
    }

    fn returned(&self) -> Version {
        self.returned.get()
    }

    fn next(&self) -> Version {
        self.begin
    }

    fn advance(&self, version: Version) {
        self.returned.set(version);
        self.tell(format!("to {}", version.0));
    }

    fn hear(&self) -> Operation<()> {
        match self.deliveries.borrow().is_empty() {
            true => pending().boxed_local(),
            false => self.done(),
        }
    }

    fn adopt(&self) -> Delivery {
        self.deliveries
            .borrow_mut()
            .pop_front()
            .expect("a delivery was heard")
    }

    fn deliver(&self) {
        self.tell("deliver");
    }

    fn catch_up(&self) {
        self.tell("latest");
    }

    fn server_version(&self) -> Version {
        Version(8)
    }

    fn raise_server(&self, version: Version) {
        self.tell(format!("server {}", version.0));
    }
}

#[test]
fn relays_deliver_before_they_advance() {
    let story = Story::new([]);
    let empty = Delivery {
        first: Version(6),
        last: Version(7),
        least_of_server: Version(8),
        has_mutations: false,
        is_latest: true,
    };
    let full = Delivery {
        first: Version(8),
        last: Version(9),
        least_of_server: Version(9),
        has_mutations: true,
        is_latest: true,
    };
    story.deliveries.borrow_mut().extend([empty, full]);
    let work = Eventual::launch(relay(story.clone()));
    assert_eq!(story.outcome(work, 1.0), None);
    assert_eq!(story.told(), "to 4 to 7 latest deliver to 9 server 9");
}

impl Progress for Story {
    fn end(&self) -> Version {
        Version(100)
    }

    fn returned(&self) -> Version {
        self.returned.get()
    }

    fn most_seen(&self) -> Version {
        self.seen
    }

    fn is_caught_up(&self) -> bool {
        self.entry == Entry::Known
    }

    fn is_consumed(&self) -> bool {
        true
    }

    fn servers_reach(&self, _version: Version) -> Operation<()> {
        self.done()
    }

    fn servers_drained(&self) -> Option<Operation<()>> {
        None
    }

    fn returns(&self, _version: Version) -> Operation<()> {
        pending().boxed_local()
    }

    fn consumed(&self) -> Operation<()> {
        self.done()
    }

    fn restarted(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn standing_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn advance(&self, version: Version) {
        self.returned.set(version);
    }
}

#[test]
fn empty_versions_count_only_when_caught_up() {
    let cases = [
        (Entry::Known, 0, 20, Some(Ok(())), 20),
        (Entry::Missing, 0, 20, None, 0),
        (Entry::Known, 30, 20, None, 0),
        (Entry::Known, 0, 100, None, 0),
        (Entry::Missing, 0, 0, Some(Ok(())), 0),
    ];
    for (entry, seen, version, expected, returned) in cases {
        let story = Story {
            entry,
            seen: Version(seen),
            ..Story::new([])
        };
        let work = Eventual::launch(reach(story.clone(), Version(version)));
        assert_eq!(story.outcome(work, 1.0), expected);
        assert_eq!(story.returned.get(), Version(returned));
    }
}
