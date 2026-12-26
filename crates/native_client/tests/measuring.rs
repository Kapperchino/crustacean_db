use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_native_client::measuring::{
    Bound, Errand, Remainder, Rests, Review, Splitting, Spreading, Totals, Tracking, run, split,
    spread, total, track, visit,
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
const EARLY: Fault = Fault::genuine(ErrorCode::FUTURE_VERSION);
const FATAL: Fault = Fault::genuine(ErrorCode::NOT_COMMITTED);

#[derive(Clone)]
struct Story {
    bench: Bench,
    told: Rc<RefCell<Vec<String>>>,
    answers: Rc<RefCell<VecDeque<Result<(), Fault>>>>,
    reviews: Rc<RefCell<VecDeque<Review>>>,
    rounds: Rc<Cell<usize>>,
}

impl Story {
    fn new(answers: impl IntoIterator<Item = Result<(), Fault>>) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            told: Rc::default(),
            answers: Rc::new(RefCell::new(answers.into_iter().collect())),
            reviews: Rc::default(),
            rounds: Rc::default(),
        }
    }

    fn tell(&self, step: impl Into<String>) {
        self.told.borrow_mut().push(step.into());
    }

    fn told(&self) -> String {
        self.told.borrow().join(" ")
    }

    fn done(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn answer(&self) -> Operation<()> {
        match self.answers.borrow_mut().pop_front() {
            Some(answer) => ready(answer).boxed_local(),
            None => pending().boxed_local(),
        }
    }

    fn next_round(&self) -> usize {
        self.rounds.set(self.rounds.get() + 1);
        self.rounds.get()
    }
}

impl Hosted for Story {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Errand for Story {
    fn start(&self) -> Option<Operation<()>> {
        None
    }

    fn tenant(&self) -> Option<Operation<()>> {
        None
    }

    fn locate(&self) -> Operation<()> {
        self.tell("locate");
        self.done()
    }

    fn review(&self) -> Review {
        self.reviews
            .borrow_mut()
            .pop_front()
            .unwrap_or(Review::Fitting)
    }

    fn ask(&self) -> Operation<()> {
        self.answer()
    }

    fn lament(&self, _fault: Fault) {}

    fn complain(&self, _fault: Fault) {
        self.tell("complain");
    }

    fn forget(&self) {
        self.tell("forget");
    }
}

#[test]
fn errands_are_run_again_until_they_fit() {
    let rests = Rests {
        crowded: 1.0,
        moved: 1.0,
        early: Some(1.0),
    };
    let story = Story::new([Err(MOVED), Err(EARLY), Ok(())]);
    story.reviews.borrow_mut().push_back(Review::Crowded);
    let work = Eventual::launch(run(story.clone(), rests));
    story.bench.run_for(5.0);
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(story.told(), "locate forget locate forget locate locate");

    let impatient = Rests {
        early: None,
        ..rests
    };
    let story = Story::new([Err(EARLY)]);
    let work = Eventual::launch(run(story.clone(), impatient));
    assert_eq!(work.outcome(), Some(&Err(EARLY)));
    assert_eq!(story.told(), "locate complain");
}

#[test]
fn a_single_visit_does_not_retry() {
    let story = Story::new([Err(MOVED)]);
    let work = Eventual::launch(visit(story.clone()));
    assert_eq!(work.outcome(), Some(&Err(MOVED)));
    assert_eq!(story.told(), "locate");
}

impl Totals for Story {
    fn ask_all(&self) -> Operation<()> {
        self.done()
    }

    fn gather(&self) -> Bound {
        Bound::Within
    }

    fn track(&self) {
        self.tell("track");
    }

    fn hear(&self) -> Operation<()> {
        self.done()
    }

    fn add(&self) -> Bound {
        match self.next_round() {
            3 => Bound::Outside,
            _ => Bound::Within,
        }
    }
}

#[test]
fn totals_are_followed_until_they_leave_their_bounds() {
    let story = Story::new([]);
    let work = Eventual::launch(total(story.clone()));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!((story.told().as_str(), story.rounds.get()), ("track", 3));
}

impl Tracking for Story {
    fn ask(&self) -> Operation<()> {
        self.answer()
    }

    fn tell(&self) {
        Story::tell(self, "told");
    }

    fn fail(&self, fault: Fault) {
        Story::tell(self, format!("fail={}", fault.code.0));
    }
}

#[test]
fn cancelled_trackers_fail_their_stream() {
    let story = Story::new([Ok(())]);
    Eventual::launch(track(story.clone())).cancel();
    assert_eq!(story.told(), "told fail=1101");
}

impl Splitting for Story {
    fn places(&self) -> usize {
        2
    }

    fn enter(&self, place: usize) {
        self.tell(place.to_string());
    }

    fn ask(&self, _place: usize) -> Operation<()> {
        self.answer()
    }

    fn take(&self) -> Result<Remainder, Fault> {
        Ok(match self.next_round() {
            1 => Remainder::Some,
            _ => Remainder::Nothing,
        })
    }

    fn finish(&self) {
        self.tell("finish");
    }

    fn complain(&self, _fault: Fault) {
        self.tell("complain");
    }
}

#[test]
fn moved_splits_come_back_empty() {
    let cases = [
        (vec![Ok(()), Ok(()), Ok(())], Ok(()), "0 1 finish"),
        (vec![Err(MOVED)], Ok(()), "0"),
        (vec![Err(FATAL)], Err(FATAL), "0 complain"),
    ];
    for (answers, expected, told) in cases {
        let story = Story::new(answers);
        let work = Eventual::launch(split(story.clone()));
        assert_eq!(work.outcome(), Some(&expected));
        assert_eq!(story.told(), told);
    }
}

impl Spreading for Story {
    fn announce(&self) {
        self.tell("begin");
    }

    fn locate(&self) -> Operation<()> {
        self.done()
    }

    fn begin(&self) -> usize {
        1
    }

    fn ask(&self, _place: usize) -> Operation<()> {
        self.answer()
    }

    fn take(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn publish(&self) -> Remainder {
        self.tell("publish");
        match self.next_round() {
            1 => Remainder::Some,
            _ => Remainder::Nothing,
        }
    }

    fn fail(&self, _fault: Fault) {
        self.tell("fail");
    }

    fn forget(&self) {
        self.tell("forget");
    }
}

#[test]
fn streams_of_splits_go_on_after_a_move() {
    let story = Story::new([Ok(()), Err(MOVED), Ok(())]);
    let work = Eventual::launch(spread(story.clone(), 1.0));
    story.bench.run_for(2.0);
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(story.told(), "begin publish forget publish");

    let story = Story::new([Err(EARLY)]);
    let work = Eventual::launch(spread(story.clone(), 1.0));
    assert_eq!(work.outcome(), Some(&Err(EARLY)));
    assert_eq!(story.told(), "begin fail");
}
