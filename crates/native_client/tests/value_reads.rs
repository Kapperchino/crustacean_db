use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_native_client::{
    reaching::{Reaching, reach},
    value::{Rest, ValueRead, read_value},
};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Hosted, Operation},
    priority::Priority,
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const MOVED: Fault = Fault::genuine(ErrorCode::WRONG_SHARD_SERVER);
const TOO_OLD: Fault = Fault::genuine(ErrorCode::TRANSACTION_TOO_OLD);
const THROTTLED: Fault = Fault::genuine(ErrorCode::GRV_PROXY_MEMORY_LIMIT_EXCEEDED);
const REST: Rest = Rest {
    seconds: 1.0,
    priority: Priority::DEFAULT_DELAY,
};

#[derive(Clone)]
struct Story {
    bench: Bench,
    told: Rc<RefCell<Vec<&'static str>>>,
    answers: Rc<RefCell<VecDeque<Result<(), Fault>>>>,
    located: Result<(), Fault>,
    is_replaced: bool,
    version: Rc<Cell<i64>>,
}

impl Story {
    fn new(answers: impl IntoIterator<Item = Result<(), Fault>>) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            told: Rc::default(),
            answers: Rc::new(RefCell::new(answers.into_iter().collect())),
            located: Ok(()),
            is_replaced: false,
            version: Rc::default(),
        }
    }

    fn tell(&self, step: &'static str) {
        self.told.borrow_mut().push(step);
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
}

impl Hosted for Story {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl ValueRead for Story {
    fn start(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn open(&self) -> Result<(), Fault> {
        Ok(())
    }

    fn locate(&self) -> Operation<()> {
        ready(self.located).boxed_local()
    }

    fn prepare(&self) {
        self.tell("ask");
    }

    fn stumble(&self) -> Option<Fault> {
        None
    }

    fn replaced(&self) -> Operation<()> {
        match self.is_replaced {
            true => ready(Ok(())).boxed_local(),
            false => pending().boxed_local(),
        }
    }

    fn ask(&self) -> Operation<()> {
        self.answer()
    }

    fn count_answer(&self) {
        self.tell("count");
    }

    fn accept(&self) {
        self.tell("accept");
    }

    fn mourn(&self) {
        self.tell("mourn");
    }

    fn log_failure(&self, _fault: Fault) {
        self.tell("log");
    }

    fn forget(&self) {
        self.tell("forget");
    }
}

#[test]
fn moved_values_are_looked_up_again() {
    let story = Story::new([Err(MOVED), Ok(())]);
    let work = Eventual::launch(read_value(story.clone(), REST));
    story.bench.run_for(2.0);
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(story.told(), "ask count mourn forget ask count accept");
}

#[test]
fn failed_lookups_and_replaced_connections_end_the_read() {
    let lost = Story {
        located: Err(MOVED),
        ..Story::new([])
    };
    let work = Eventual::launch(read_value(lost.clone(), REST));
    assert_eq!(work.outcome(), Some(&Err(MOVED)));
    assert_eq!(lost.told(), "");

    let replaced = Story {
        is_replaced: true,
        ..Story::new([])
    };
    let work = Eventual::launch(read_value(replaced.clone(), REST));
    assert_eq!(work.outcome(), Some(&Err(TOO_OLD)));
    assert_eq!(replaced.told(), "ask count mourn log");
}

#[test]
fn cancelled_reads_are_logged() {
    let story = Story::new([]);
    Eventual::launch(read_value(story.clone(), REST)).cancel();
    assert_eq!(story.told(), "ask count mourn log");
}

impl Reaching for Story {
    fn proxies_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }

    fn ask(&self) -> Operation<()> {
        self.version.set(self.version.get() + 4);
        self.answer()
    }

    fn accept(&self) -> Version {
        Version(self.version.get())
    }

    fn complain(&self, _fault: Fault) {
        self.tell("complain");
    }
}

#[test]
fn versions_are_awaited_through_throttling() {
    let story = Story::new([Ok(()), Err(THROTTLED), Ok(())]);
    let work = Eventual::launch(reach(story.clone(), Version(12), REST, 1.0));
    story.bench.run_for(5.0);
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(story.told(), "");

    let story = Story::new([Err(MOVED)]);
    let work = Eventual::launch(reach(story.clone(), Version(12), REST, 1.0));
    assert_eq!(work.outcome(), Some(&Err(MOVED)));
    assert_eq!(story.told(), "complain");
}
