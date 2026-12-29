use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_native_client::feed::{
    cache::{Cached, Occupancy, Reading, Recording},
    check::{FeedCheck, Side},
    cursor::{Cursor, Reply},
    gathering::{Content, Gathering, gather},
    merge::Round,
    part::{Arrival, Head, Part, follow_part},
    reader::{Page, Reader, Sent, Shipment, Store, Supply, read_feed},
    twin::{Difference, TwinFeed, compare_feeds},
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

const FINISHED: Fault = Fault::genuine(ErrorCode::END_OF_STREAM);
const MOVED: Fault = Fault::genuine(ErrorCode::WRONG_SHARD_SERVER);

#[derive(Clone)]
struct Diary {
    bench: Bench,
    told: Rc<RefCell<Vec<String>>>,
}

impl Diary {
    fn new() -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            told: Rc::default(),
        }
    }

    fn tell(&self, step: impl Into<String>) {
        self.told.borrow_mut().push(step.into());
    }

    fn told(&self) -> String {
        self.told.borrow().join(" ")
    }
}

impl Hosted for Diary {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

fn done() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

fn next<T: 'static>(script: &RefCell<VecDeque<Result<T, Fault>>>) -> Operation<T> {
    match script.borrow_mut().pop_front() {
        Some(outcome) => ready(outcome).boxed_local(),
        None => pending().boxed_local(),
    }
}

type Replies = Rc<RefCell<VecDeque<Result<Vec<Head>, Fault>>>>;

#[derive(Clone)]
struct Server {
    diary: Diary,
    replies: Replies,
    reply: Rc<RefCell<Vec<Head>>>,
    server: Rc<Cell<Version>>,
}

impl Server {
    fn sending(replies: impl IntoIterator<Item = Result<Vec<Head>, Fault>>) -> Self {
        Self {
            diary: Diary::new(),
            replies: Rc::new(RefCell::new(replies.into_iter().collect())),
            reply: Rc::default(),
            server: Rc::new(Cell::new(Version(0))),
        }
    }
}

impl Hosted for Server {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.diary.bench
    }
}

impl Part for Server {
    fn hear(&self) -> Operation<()> {
        match self.replies.borrow_mut().pop_front() {
            Some(outcome) => {
                let reply = outcome.map(|reply| {
                    self.reply.replace(reply);
                });
                ready(reply).boxed_local()
            }
            None => pending().boxed_local(),
        }
    }

    fn arrival(&self) -> Arrival {
        let reply = self.reply.borrow();
        Arrival {
            reply: Reply {
                batches: reply.len(),
                first_mutations: reply[0].mutations,
                first: reply[0].version,
            },
            last: reply[reply.len() - 1].version,
            least_of_server: reply[0].version,
            is_latest: true,
        }
    }

    fn adopt(&self) {
        self.diary.tell("adopt");
    }

    fn is_quiet(&self) -> bool {
        self.replies.borrow().is_empty()
    }

    fn is_consumed(&self) -> bool {
        true
    }

    fn consumed(&self) -> Operation<()> {
        done()
    }

    fn wish(&self, version: Version) {
        self.diary.tell(format!("wish{}", version.0));
    }

    fn batch(&self, position: usize) -> Head {
        self.reply.borrow()[position]
    }

    fn pass_on(&self, position: usize) {
        self.diary.tell(format!("pass{position}"));
    }

    fn pass_empty(&self) -> Version {
        self.diary.tell(format!("empty{}", self.server.get().0));
        self.server.get()
    }

    fn end(&self, fault: Fault) {
        self.diary.tell(format!("end{}", fault.code.0));
    }

    fn is_current(&self) -> bool {
        true
    }

    fn catch_up(&self) {
        self.diary.tell("latest");
    }

    fn server_version(&self) -> Version {
        self.server.get()
    }

    fn server_reaches(&self, version: Version) -> Operation<()> {
        match self.server.get() >= version {
            true => done(),
            false => pending().boxed_local(),
        }
    }

    fn raise_server(&self, version: Version) {
        self.server.set(version);
        self.diary.tell(format!("raise{}", version.0));
    }
}

fn head(version: i64, mutations: usize) -> Head {
    Head {
        version: Version(version),
        mutations,
    }
}

#[test]
fn a_part_skips_the_greeting_and_versions_it_has_passed() {
    let cases = [
        (
            vec![
                Ok(vec![head(4, 0)]),
                Ok(vec![head(6, 1), head(8, 2)]),
                Ok(vec![head(8, 0), head(9, 1)]),
            ],
            "adopt pass0 wish6 pass1 wish8 latest raise6 adopt pass1 wish9 raise8 end1",
        ),
        (vec![Err(MOVED)], "end1001"),
        (vec![Ok(vec![head(4, 0)]), Err(FINISHED)], "end1"),
    ];
    for (replies, told) in cases {
        let server = Server::sending(replies);
        let cursor = Cursor::over(Version(5), Version(10));
        let work = Eventual::launch(follow_part(server.clone(), cursor));
        assert_eq!(work.outcome(), Some(&Ok(())));
        assert_eq!(server.diary.told(), told);
    }
}

#[test]
fn a_part_at_the_latest_version_passes_empty_versions_on() {
    let server = Server::sending([Ok(vec![head(7, 1)])]);
    server.server.set(Version(8));
    let cursor = Cursor::over(Version(5), Version(20));
    let work = Eventual::launch(follow_part(server.clone(), cursor));
    assert_eq!(server.diary.told(), "adopt pass0 wish7 latest empty8");
    work.cancel();
    assert_eq!(server.diary.told(), "adopt pass0 wish7 latest empty8");
}

type Heads = Rc<RefCell<Vec<VecDeque<i64>>>>;

#[derive(Clone)]
struct Table {
    diary: Diary,
    heads: Heads,
    returned: Rc<Cell<Version>>,
    next: Rc<Cell<Version>>,
}

impl Hosted for Table {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.diary.bench
    }
}

impl Gathering for Table {
    fn streams(&self) -> usize {
        self.heads.borrow().len()
    }

    fn failed(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn hear(&self, stream: usize) -> Operation<i64> {
        let version = self.heads.borrow_mut()[stream].pop_front();
        ready(version.ok_or(FINISHED)).boxed_local()
    }

    fn is_consumed(&self) -> bool {
        true
    }

    fn consumed(&self) -> Operation<()> {
        done()
    }

    fn returned(&self) -> Version {
        self.returned.get()
    }

    fn advance(&self, version: Version) {
        self.returned.set(version);
    }

    fn next(&self) -> Version {
        self.next.get()
    }

    fn unite(&self, round: &Round) -> Content {
        self.next.set(Version(round.version.0 + 1));
        let mut streams = round.streams.clone();
        streams.sort();
        self.diary.tell(format!("{}:{streams:?}", round.version.0));
        match round.version.0 % 2 {
            0 => Content::Nothing,
            _ => Content::Mutations,
        }
    }

    fn deliver(&self) {
        self.diary.tell("deliver");
    }
}

#[test]
fn gathered_streams_are_merged_by_version_until_all_end() {
    let heads = [vec![5, 7], vec![5, 6], vec![]];
    let table = Table {
        diary: Diary::new(),
        heads: Rc::new(RefCell::new(heads.map(VecDeque::from).into())),
        returned: Rc::new(Cell::new(Version(0))),
        next: Rc::new(Cell::new(Version(5))),
    };
    let work = Eventual::launch(gather(table.clone()));
    table.diary.bench.run_for(1.0);
    assert_eq!(work.outcome(), Some(&Err(FINISHED)));
    assert_eq!(table.diary.told(), "5:[0, 1] deliver 6:[1] 7:[0] deliver");
    assert_eq!(table.returned.get(), Version(7));
}

#[derive(Clone)]
struct Desk {
    diary: Diary,
    store: Store,
    cached: Option<Cached>,
    begin: Rc<Cell<Version>>,
    shipments: Rc<RefCell<VecDeque<Result<Shipment, Fault>>>>,
    follows: Option<Result<(), Fault>>,
}

const CACHED: Cached = Cached {
    version: Version(3),
    latest: Version(9),
    popped: Version(2),
    occupancy: Occupancy::Idle,
};

impl Desk {
    fn new(store: Store, cached: Option<Cached>) -> Self {
        Self {
            diary: Diary::new(),
            store,
            cached,
            begin: Rc::new(Cell::new(Version(5))),
            shipments: Rc::default(),
            follows: Some(Ok(())),
        }
    }
}

impl Hosted for Desk {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.diary.bench
    }
}

impl Reader for Desk {
    fn store(&self) -> Store {
        self.store
    }

    fn store_filled(&self) -> Operation<()> {
        done()
    }

    fn learn_prefix(&self) -> Operation<()> {
        done()
    }

    fn cached(&self) -> Option<Cached> {
        self.cached
    }

    fn reading(&self) -> Reading {
        Reading {
            original_begin: Version(5),
            begin: self.begin.get(),
            end: Version::LAST,
        }
    }

    fn load(&self) -> Operation<()> {
        self.diary.tell("load");
        done()
    }

    fn page(&self) -> Page {
        let rows = self.shipments.borrow().len();
        Page {
            rows,
            supply: Supply::Exhausted,
        }
    }

    fn send(&self, row: usize) -> Result<Shipment, Fault> {
        self.diary.tell(format!("send{row}"));
        self.shipments.borrow_mut().pop_front().unwrap()
    }

    fn consumed(&self) -> Operation<()> {
        done()
    }

    fn return_sent(&self) {
        self.diary.tell("return");
    }

    fn step(&self) {
        self.begin.set(Version(self.begin.get().0 + 1));
    }

    fn record(&self, recording: Recording) {
        self.diary.tell(format!("{recording:?}"));
    }

    fn follow(&self) -> Operation<()> {
        self.diary.tell(format!("follow{}", self.begin.get().0));
        match self.follows {
            Some(outcome) => ready(outcome).boxed_local(),
            None => pending().boxed_local(),
        }
    }

    fn end(&self, fault: Fault) {
        self.diary.tell(format!("end{}", fault.code.0));
    }

    fn retire(&self) {
        self.diary.tell("retire");
    }
}

#[test]
fn a_reader_takes_the_disk_first_and_then_the_servers() {
    let popped = Cached {
        popped: Version(6),
        ..CACHED
    };
    let row = |sent, supply| Ok(Shipment { sent, supply });
    let cases = [
        (Store::Absent, None, vec![], "follow5 retire"),
        (Store::Present, None, vec![], "Create follow5 retire"),
        (Store::Present, Some(popped), vec![], "end1066 retire"),
        (
            Store::Present,
            Some(CACHED),
            vec![
                row(Sent::Nothing, Supply::Open),
                row(Sent::Mutations, Supply::Open),
            ],
            "load send0 send1 return Continue follow7 retire",
        ),
        (
            Store::Present,
            Some(CACHED),
            vec![
                row(Sent::Mutations, Supply::Ended),
                row(Sent::Mutations, Supply::Open),
            ],
            "load send0 return end1 retire",
        ),
    ];
    for (store, cached, shipments, told) in cases {
        let desk = Desk::new(store, cached);
        desk.shipments.borrow_mut().extend(shipments);
        let work = Eventual::launch(read_feed(desk.clone()));
        desk.diary.bench.run_for(1.0);
        assert_eq!(work.outcome(), Some(&Ok(())));
        assert_eq!(desk.diary.told(), told);
    }
}

#[test]
fn a_reader_retires_its_record_once_however_it_ends() {
    let failed = Desk {
        follows: Some(Err(MOVED)),
        ..Desk::new(Store::Absent, None)
    };
    let work = Eventual::launch(read_feed(failed.clone()));
    assert_eq!(work.outcome(), Some(&Err(MOVED)));
    assert_eq!(failed.diary.told(), "follow5 retire");

    let cancelled = Desk {
        follows: None,
        ..Desk::new(Store::Absent, None)
    };
    let work = Eventual::launch(read_feed(cancelled.clone()));
    assert_eq!(cancelled.diary.told(), "follow5");
    work.cancel();
    assert_eq!(cancelled.diary.told(), "follow5 retire");
}

#[derive(Clone)]
struct Pair {
    diary: Diary,
    check: Rc<RefCell<FeedCheck>>,
    storage: Rc<RefCell<VecDeque<Result<i64, Fault>>>>,
    test: Rc<RefCell<VecDeque<Result<i64, Fault>>>>,
    heard: Rc<Cell<i64>>,
}

impl Pair {
    fn saying(storage: Vec<Result<i64, Fault>>, test: Vec<Result<i64, Fault>>) -> Self {
        Self {
            diary: Diary::new(),
            check: Rc::new(RefCell::new(FeedCheck::starting_at(Version(1)))),
            storage: Rc::new(RefCell::new(storage.into())),
            test: Rc::new(RefCell::new(test.into())),
            heard: Rc::default(),
        }
    }
}

impl Hosted for Pair {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.diary.bench
    }
}

impl TwinFeed for Pair {
    fn consult<T>(&self, question: impl FnOnce(&mut FeedCheck) -> T) -> T {
        question(&mut self.check.borrow_mut())
    }

    fn hear_storage(&self) -> Operation<i64> {
        next(&self.storage)
    }

    fn hear_test(&self) -> Operation<()> {
        match self.test.borrow_mut().pop_front() {
            Some(outcome) => ready(outcome.map(|version| self.heard.set(version))).boxed_local(),
            None => pending().boxed_local(),
        }
    }

    fn adopt_test(&self) {
        let version = Version(self.heard.get());
        self.check.borrow_mut().add(Side::Test, version);
    }

    fn count_timeout(&self) {
        self.diary.tell("timeout");
    }

    fn blame(&self, side: Side, fault: Fault) {
        self.diary.tell(format!("{side:?}{}", fault.code.0));
    }

    fn record(&self, difference: Difference) {
        let Difference { storage, test, .. } = difference;
        self.diary.tell(format!("{}!={}", storage.0, test.0));
    }

    fn complete(&self) {
        self.diary.tell("complete");
    }
}

#[test]
fn twins_are_compared_until_one_differs_fails_or_falls_silent() {
    let cases = [
        (
            vec![Ok(3), Ok(4), Err(FINISHED)],
            vec![Ok(3), Ok(4), Err(FINISHED)],
            Some(Ok(())),
            "complete",
        ),
        (
            vec![Ok(3), Ok(5)],
            vec![Ok(3), Ok(4)],
            Some(Ok(())),
            "5!=4 complete",
        ),
        (vec![Ok(3)], vec![], Some(Ok(())), "timeout complete"),
        (
            vec![Ok(3)],
            vec![Err(MOVED)],
            Some(Ok(())),
            "Test1001 complete",
        ),
        (
            vec![Err(MOVED)],
            vec![],
            Some(Err(MOVED)),
            "complete Storage1001",
        ),
        (vec![], vec![], None, ""),
    ];
    for (storage, test, outcome, told) in cases {
        let pair = Pair::saying(storage, test);
        let work = Eventual::launch(compare_feeds(pair.clone(), 2.0));
        pair.diary.bench.run_for(3.0);
        assert_eq!(work.outcome().cloned(), outcome);
        assert_eq!(pair.diary.told(), told);
    }
}
