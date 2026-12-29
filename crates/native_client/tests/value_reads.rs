use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_native_client::{
    chart::Direction,
    fallback::{Bound, Extent, Fallback, Finding, Reach, read_resolved},
    reaching::{Reaching, reach},
    reading::{Reading, Recourse, Rest, Step, read},
    write_check::{Judgment, WriteCheck, check_writes},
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
    steps: Rc<RefCell<VecDeque<Step>>>,
    recourse: Recourse,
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
            steps: Rc::default(),
            recourse: Recourse::Retry,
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

impl Reading for Story {
    fn start(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn open(&self) -> Result<Step, Fault> {
        Ok(Step::Locate)
    }

    fn locate(&self) -> Operation<()> {
        ready(self.located).boxed_local()
    }

    fn prepare(&self) -> Result<(), Fault> {
        self.tell("ask");
        Ok(())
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

    fn accept(&self) -> Result<Step, Fault> {
        self.tell("accept");
        Ok(self.steps.borrow_mut().pop_front().unwrap_or(Step::Done))
    }

    fn fall_back(&self) -> Operation<()> {
        self.tell("back");
        self.answer()
    }

    fn mourn(&self, _fault: Fault) {
        self.tell("mourn");
    }

    fn recourse(&self, fault: Fault) -> Recourse {
        match Recourse::from(fault.code) {
            Recourse::Retry => self.recourse,
            recourse => recourse,
        }
    }

    fn log_failure(&self, _fault: Fault) {
        self.tell("log");
    }

    fn forget(&self) {
        self.tell("forget");
    }

    fn abandon(&self) {
        self.tell("abandon");
    }
}

#[test]
fn moved_values_are_looked_up_again() {
    let story = Story::new([Err(MOVED), Ok(())]);
    let work = Eventual::launch(read(story.clone(), REST));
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
    let work = Eventual::launch(read(lost.clone(), REST));
    assert_eq!(work.outcome(), Some(&Err(MOVED)));
    assert_eq!(lost.told(), "abandon");

    let replaced = Story {
        is_replaced: true,
        ..Story::new([])
    };
    let work = Eventual::launch(read(replaced.clone(), REST));
    assert_eq!(work.outcome(), Some(&Err(TOO_OLD)));
    assert_eq!(replaced.told(), "ask count mourn log abandon");
}

#[test]
fn cancelled_reads_are_logged() {
    let story = Story::new([]);
    Eventual::launch(read(story.clone(), REST)).cancel();
    assert_eq!(story.told(), "ask count mourn log abandon");
}

#[test]
fn a_read_goes_on_until_its_answers_are_complete() {
    let story = Story::new([Ok(()), Ok(()), Ok(())]);
    *story.steps.borrow_mut() = [Step::Ask, Step::Locate].into();
    let work = Eventual::launch(read(story.clone(), REST));
    assert_eq!(work.outcome(), Some(&Ok(())));
    let told = "ask count accept ask count accept ask count accept";
    assert_eq!(story.told(), told);
}

#[test]
fn a_read_falls_back_after_an_empty_answer_or_a_moved_shard() {
    let empty = Story::new([Ok(()), Ok(())]);
    *empty.steps.borrow_mut() = [Step::FallBack].into();
    let work = Eventual::launch(read(empty.clone(), REST));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(empty.told(), "ask count accept back");

    let failed = Story::new([Ok(()), Err(TOO_OLD)]);
    *failed.steps.borrow_mut() = [Step::FallBack].into();
    let work = Eventual::launch(read(failed.clone(), REST));
    assert_eq!(work.outcome(), Some(&Err(TOO_OLD)));
    assert_eq!(failed.told(), "ask count accept back mourn log abandon");

    let moved = Story {
        recourse: Recourse::FallBack,
        ..Story::new([Err(MOVED), Err(TOO_OLD)])
    };
    let work = Eventual::launch(read(moved.clone(), REST));
    assert_eq!(work.outcome(), Some(&Err(TOO_OLD)));
    assert_eq!(moved.told(), "ask count mourn forget back abandon");
}

#[derive(Clone)]
struct Bounds {
    story: Story,
    extent: Extent,
    finding: Finding,
    reach: Rc<Cell<Option<Reach>>>,
}

impl Hosted for Bounds {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.story.bench
    }
}

impl Fallback for Bounds {
    fn resolve(&self, bound: Bound) -> Operation<()> {
        self.story.tell(match bound {
            Bound::Begin => "begin",
            Bound::End => "end",
        });
        ready(Ok(())).boxed_local()
    }

    fn extent(&self) -> Extent {
        self.extent
    }

    fn read(&self) -> Operation<()> {
        self.story.tell("read");
        self.story.answer()
    }

    fn finding(&self) -> Finding {
        self.finding
    }

    fn finish(&self, reach: Reach) {
        self.reach.set(Some(reach));
    }
}

#[test]
fn a_fallback_resolves_both_ends_and_tells_how_far_it_reached() {
    let bounds = |extent, direction, more| Bounds {
        story: Story::new([Ok(())]),
        extent,
        finding: Finding {
            direction,
            more,
            from_first_key: true,
            to_last_key: true,
        },
        reach: Rc::default(),
    };
    let empty = bounds(Extent::Empty, Direction::Forward, false);
    let work = Eventual::launch(read_resolved(empty.clone()));
    assert_eq!(work.outcome(), Some(&Ok(())));
    assert_eq!(
        (empty.story.told().as_str(), empty.reach.get()),
        ("begin end", None)
    );
    let cases = [
        (Direction::Forward, false, true, true),
        (Direction::Forward, true, true, false),
        (Direction::Backward, false, true, true),
        (Direction::Backward, true, false, true),
    ];
    for (direction, more, from_start, to_end) in cases {
        let rows = bounds(Extent::Rows, direction, more);
        Eventual::launch(read_resolved(rows.clone())).into_future();
        assert_eq!(rows.reach.get(), Some(Reach { from_start, to_end }));
    }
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

#[derive(Clone)]
struct Checked {
    story: Story,
    judgments: Rc<RefCell<VecDeque<Judgment>>>,
}

impl Hosted for Checked {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.story.bench
    }
}

impl WriteCheck for Checked {
    fn committed(&self) -> Operation<()> {
        self.story.answer()
    }

    fn tell(&self, outcome: Result<(), Fault>) {
        self.story.tell(match outcome {
            Ok(()) => "committed",
            Err(_) => "failed",
        });
    }

    fn expect(&self) -> Result<usize, Fault> {
        Ok(self.judgments.borrow().len())
    }

    fn read(&self, _position: usize) -> Operation<()> {
        self.story.tell("read");
        self.story.answer()
    }

    fn judge(&self, position: usize) -> Judgment {
        self.judgments.borrow()[position]
    }

    fn praise(&self) {
        self.story.tell("praise");
    }

    fn lament(&self, _fault: Fault) {
        self.story.tell("lament");
    }
}

#[test]
fn writes_are_read_back_until_one_is_wrong() {
    use Judgment::{Right, Wrong};
    let cases = [
        (vec![Err(MOVED)], vec![Right], "failed"),
        (
            vec![Ok(()); 3],
            vec![Right, Right],
            "committed read read praise",
        ),
        (vec![Ok(()); 3], vec![Wrong, Right], "committed read"),
        (
            vec![Ok(()), Err(TOO_OLD)],
            vec![Right],
            "committed read lament",
        ),
        (vec![Ok(())], vec![], "committed praise"),
    ];
    for (answers, judgments, told) in cases {
        let checked = Checked {
            story: Story::new(answers),
            judgments: Rc::new(RefCell::new(judgments.into())),
        };
        let work = Eventual::launch(check_writes(checked.clone()));
        checked.story.bench.run_for(2.0);
        assert!(work.is_settled());
        assert_eq!(checked.story.told(), told);
    }
}
