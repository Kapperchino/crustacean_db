use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_native_client::feed::upkeep::{
    Filling, Pace, Patience, Remains, Shelf, Use, fill, keep_pace, keep_tidy,
};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const OVERLOADED: Fault = Fault::genuine(ErrorCode::SERVER_OVERLOADED);

#[derive(Clone)]
struct Story {
    bench: Bench,
    version: Rc<Cell<Version>>,
    answers: Rc<RefCell<VecDeque<Result<i64, Fault>>>>,
    uses: Rc<RefCell<Vec<Use>>>,
    asked: Rc<RefCell<Vec<f64>>>,
}

impl Story {
    fn new(answers: impl IntoIterator<Item = Result<i64, Fault>>, uses: Vec<Use>) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            version: Rc::new(Cell::new(Version(1))),
            answers: Rc::new(RefCell::new(answers.into_iter().collect())),
            uses: Rc::new(RefCell::new(uses)),
            asked: Rc::default(),
        }
    }
}

impl Hosted for Story {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Pace for Story {
    fn version(&self) -> Version {
        self.version.get()
    }

    fn desired(&self) -> Version {
        Version(10)
    }

    fn reaches(&self, _version: Version) -> Operation<()> {
        pending().boxed_local()
    }

    fn desires(&self, _version: Version) -> Operation<()> {
        pending().boxed_local()
    }

    fn ask(&self, _version: Version) -> Operation<i64> {
        self.asked.borrow_mut().push(self.bench.now());
        let answer = self.answers.borrow_mut().pop_front();
        ready(answer.expect("an answer is scripted")).boxed_local()
    }

    fn advance(&self, version: Version) {
        self.version.set(version);
    }
}

#[test]
fn overloaded_servers_are_left_alone_for_a_while() {
    let story = Story::new([Err(OVERLOADED), Ok(12)], Vec::new());
    let start = story.bench.now();
    let patience = Patience {
        batch: 1.0,
        rest: 3.0,
    };
    let work = Eventual::launch(keep_pace(story.clone(), patience));
    story.bench.run_for(10.0);
    assert!(!work.is_settled());
    assert_eq!(*story.asked.borrow(), [start + 1.0, start + 4.0]);
    assert_eq!(story.version.get(), Version(12));
}

impl Shelf for Story {
    fn filled(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn uses(&self) -> Vec<Use> {
        self.uses.borrow().clone()
    }

    fn discard(&self, position: usize) {
        self.uses.borrow_mut().remove(position);
    }
}

#[test]
fn one_idle_feed_is_discarded_per_sweep() {
    let idle = Use::Idle { since: -100.0 };
    let story = Story::new([], vec![Use::Active, idle, idle]);
    let work = Eventual::launch(keep_tidy(story.clone(), 1.0));
    story.bench.run_for(2.0);
    assert_eq!(*story.uses.borrow(), [Use::Active, idle]);
    story.bench.run_for(5.0);
    assert_eq!(*story.uses.borrow(), [Use::Active]);
    assert!(!work.is_settled());
}

impl Filling for Story {
    fn read(&self) -> Operation<()> {
        self.asked.borrow_mut().push(self.bench.now());
        ready(Ok(())).boxed_local()
    }

    fn shelve(&self) -> Result<Remains, Fault> {
        Ok(match self.asked.borrow().len() {
            1 => Remains::More,
            _ => Remains::Nothing,
        })
    }
}

#[test]
fn the_cache_is_read_to_its_end() {
    let story = Story::new([], Vec::new());
    let work = Eventual::launch(fill(story.clone()));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(story.asked.borrow().len(), 2);
}
