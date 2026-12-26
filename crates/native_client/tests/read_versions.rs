use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_native_client::{
    batching::{BatchPolicy, Contact, Freshness},
    locating::{Locating, Reach, Remainder, Warming, locate, warm},
    read_version::{
        Arrival, Complaints, Consulting, Gathering, Renewing, Standing, arrive, consult, gather,
        renew,
    },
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

const OVERLOADED: Fault = Fault::genuine(ErrorCode::COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED);
const THROTTLED: Fault = Fault::genuine(ErrorCode::BATCH_TRANSACTION_THROTTLED);
const CONFLICT: Fault = Fault::genuine(ErrorCode::NOT_COMMITTED);

type Answers = Rc<RefCell<VecDeque<Result<(), Fault>>>>;

#[derive(Clone)]
struct Story {
    bench: Bench,
    told: Rc<RefCell<Vec<String>>>,
    answers: Answers,
    waiting: Rc<Cell<usize>>,
    held: Rc<Cell<usize>>,
    size: usize,
    is_locked: bool,
    is_throttled: bool,
}

impl Story {
    fn new(answers: impl IntoIterator<Item = Result<(), Fault>>) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            told: Rc::default(),
            answers: Rc::new(RefCell::new(answers.into_iter().collect())),
            waiting: Rc::default(),
            held: Rc::default(),
            size: 2,
            is_locked: false,
            is_throttled: false,
        }
    }

    fn tell(&self, step: impl Into<String>) {
        self.told.borrow_mut().push(step.into());
    }

    fn told(&self) -> String {
        self.told.borrow().join(" ")
    }

    fn answer(&self) -> Operation<()> {
        match self.answers.borrow_mut().pop_front() {
            Some(answer) => ready(answer).boxed_local(),
            None => pending().boxed_local(),
        }
    }

    fn done(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
}

impl Hosted for Story {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Locating for Story {
    fn back_off(&self) -> Operation<()> {
        self.done()
    }

    fn count_request(&self) {
        self.tell("ask");
    }

    fn proxies_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn ask(&self) -> Operation<()> {
        self.answer()
    }

    fn accept(&self) -> Result<usize, Fault> {
        Ok(self.size)
    }

    fn remember(&self, shard: usize) -> Result<(), Fault> {
        self.tell(shard.to_string());
        Ok(())
    }

    fn conclude(&self) {
        self.tell("done");
    }

    fn lament_overload(&self, _fault: Fault) {
        self.tell("overloaded");
    }
}

#[test]
fn overloaded_proxies_are_asked_again() {
    let story = Story::new([Err(OVERLOADED), Ok(())]);
    let work = Eventual::launch(locate(story.clone(), Reach::Range));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(story.told(), "ask overloaded ask 0 1 done");

    let story = Story::new([Err(CONFLICT)]);
    let work = Eventual::launch(locate(story, Reach::Key));
    assert_eq!(work.outcome(), Some(&Err(CONFLICT)));
}

impl Warming for Story {
    fn start(&self) -> Operation<()> {
        self.done()
    }

    fn locate(&self) -> Operation<()> {
        self.held.set(self.held.get() + 1);
        self.done()
    }

    fn remainder(&self) -> Remainder {
        Remainder::Some
    }

    fn most_ranges(&self) -> i64 {
        230
    }

    fn advance(&self) {}

    fn begin_reading(&self) {
        self.tell(self.held.get().to_string());
    }

    fn read_version(&self) -> Operation<()> {
        self.done()
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        ready(Err(fault)).boxed_local()
    }
}

#[test]
fn warming_stops_when_the_cache_is_full() {
    let story = Story::new([]);
    let work = Eventual::launch(warm(story.clone(), 10));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(story.told(), "20");
    assert_eq!(story.held.get(), 23);
}

impl Consulting for Story {
    fn begin(&self) {}

    fn prepare(&self) {
        self.tell("prepare");
    }

    fn proxies_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn ask(&self) -> Operation<()> {
        self.answer()
    }

    fn accept(&self) -> Result<Standing, Fault> {
        self.held.set(self.held.get() + 1);
        Ok(match self.held.get() {
            1 => Standing::Stale,
            _ => Standing::Current,
        })
    }

    fn complain(&self, _fault: Fault) {
        self.tell("complain");
    }
}

#[test]
fn stale_proxies_are_not_believed() {
    let cases = [
        (vec![Ok(()), Ok(())], Ok(()), "prepare prepare"),
        (vec![Err(THROTTLED)], Err(THROTTLED), "prepare"),
        (vec![Err(CONFLICT)], Err(CONFLICT), "prepare complain"),
    ];
    for (answers, expected, told) in cases {
        let story = Story::new(answers);
        let work = Eventual::launch(consult(story.clone(), Complaints::Unexpected));
        assert_eq!(work.outcome(), Some(&expected));
        assert_eq!(story.told(), told);
    }
}

impl Gathering for Story {
    fn hear(&self) -> Operation<()> {
        match self.waiting.get() {
            0 => pending().boxed_local(),
            _ => self.done(),
        }
    }

    fn latency(&self) -> Operation<f64> {
        pending().boxed_local()
    }

    fn collected(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn take(&self) -> usize {
        self.waiting.set(self.waiting.get() - 1);
        self.held.set(self.held.get() + 1);
        self.held.get()
    }

    fn count_full(&self) {
        self.tell("full");
    }

    fn count_expired(&self) {
        self.tell("expired");
    }

    fn sample(&self, _latency: f64) {}

    fn dispatch(&self) {
        self.tell(self.held.take().to_string());
    }
}

#[test]
fn batches_leave_when_full_or_late() {
    let story = Story::new([]);
    story.waiting.set(5);
    let policy = BatchPolicy {
        most_requests: 3,
        longest: 1.0,
    };
    let work = Eventual::launch(gather(story.clone(), policy));
    assert_eq!(story.told(), "full 3");
    story.bench.run_for(0.1);
    assert_eq!(story.told(), "full 3 expired 2");
    assert!(!work.is_settled());
}

impl Arrival for Story {
    fn reply(&self) -> Operation<()> {
        self.done()
    }

    fn note(&self) {
        self.tell("note");
    }

    fn is_locked_out(&self) -> bool {
        self.is_locked
    }

    fn count_completed(&self) -> Result<(), Fault> {
        self.tell("completed");
        Ok(())
    }

    fn is_throttled(&self) -> bool {
        self.is_throttled
    }

    fn count_throttled(&self) {
        self.tell("throttled");
    }

    fn publish(&self) {
        self.tell("publish");
    }
}

#[test]
fn locked_and_throttled_transactions_get_no_version() {
    let locked = Fault::genuine(ErrorCode::DATABASE_LOCKED);
    let throttled = Fault::genuine(ErrorCode::TAG_THROTTLED);
    let cases = [
        (false, false, Ok(()), "note completed publish"),
        (true, true, Err(locked), "note"),
        (false, true, Err(throttled), "note completed throttled"),
    ];
    for (is_locked, is_throttled, expected, told) in cases {
        let story = Story {
            is_locked,
            is_throttled,
            ..Story::new([])
        };
        let work = Eventual::launch(arrive(story.clone()));
        assert_eq!(work.outcome(), Some(&expected));
        assert_eq!(story.told(), told);
    }
}

impl Renewing for Story {
    fn is_off(&self) -> bool {
        false
    }

    fn refresh(&self) -> Operation<()> {
        self.done()
    }

    fn confirmed(&self) -> f64 {
        -100.0
    }

    fn contacted(&self) -> f64 {
        -100.0
    }

    fn describe(&self, _contact: Contact, _now: f64) {}

    fn read_version(&self) -> Operation<()> {
        self.answer()
    }

    fn renewed(&self, _asked: f64, _delay: f64) {
        self.tell("renewed");
    }

    fn lament(&self, fault: Fault) {
        self.tell(format!("lament={}", fault.code.0));
    }

    fn recover(&self, _fault: Fault) -> Operation<()> {
        self.done()
    }

    fn back_off(&self) -> Operation<()> {
        self.done()
    }

    fn fail(&self, fault: Fault) {
        self.tell(format!("fail={}", fault.code.0));
    }
}

#[test]
fn cancelled_renewals_are_reported_twice() {
    let story = Story::new([Ok(()), Err(CONFLICT)]);
    let freshness = Freshness {
        longest_lag: 1.0,
        longest_silence: 1.0,
    };
    let work = Eventual::launch(renew(story.clone(), freshness));
    assert_eq!(story.told(), "renewed lament=1020");
    work.cancel();
    assert_eq!(story.told(), "renewed lament=1020 lament=1101 fail=1101");
}
