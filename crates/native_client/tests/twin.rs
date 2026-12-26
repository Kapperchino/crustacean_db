use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_native_client::twin::{Agreement, Comparing, compare};
use crustacean_runtime::{
    eventual::Eventual,
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const END: Fault = Fault::genuine(ErrorCode::END_OF_STREAM);
const BROKEN: Fault = Fault::genuine(ErrorCode::BROKEN_PROMISE);

type Answers = Rc<RefCell<VecDeque<Result<(), Fault>>>>;

#[derive(Clone)]
struct Pair {
    bench: Bench,
    primary: Answers,
    twin: Answers,
    agreement: Agreement,
    told: Rc<RefCell<Vec<&'static str>>>,
    finished: Rc<Cell<usize>>,
}

impl Pair {
    fn new(
        primary: impl IntoIterator<Item = Result<(), Fault>>,
        twin: impl IntoIterator<Item = Result<(), Fault>>,
    ) -> Self {
        Self {
            bench: Bench::new(Dice::seeded(1)),
            primary: Rc::new(RefCell::new(primary.into_iter().collect())),
            twin: Rc::new(RefCell::new(twin.into_iter().collect())),
            agreement: Agreement::Same,
            told: Rc::default(),
            finished: Rc::default(),
        }
    }

    fn tell(&self, step: &'static str) {
        self.told.borrow_mut().push(step);
    }

    fn told(&self) -> String {
        self.told.borrow().join(" ")
    }
}

fn next(answers: &Answers) -> Operation<()> {
    match answers.borrow_mut().pop_front() {
        Some(answer) => ready(answer).boxed_local(),
        None => pending().boxed_local(),
    }
}

impl Hosted for Pair {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Comparing for Pair {
    fn hear_primary(&self) -> Operation<()> {
        next(&self.primary)
    }

    fn hear_twin(&self) -> Operation<()> {
        next(&self.twin)
    }

    fn blame_primary(&self, _fault: Fault) {
        self.tell("primary");
    }

    fn blame_twin(&self, _fault: Fault) {
        self.tell("twin");
    }

    fn count_timeout(&self) {
        self.tell("timeout");
    }

    fn count_comparison(&self) {
        self.tell("count");
    }

    fn compare(&self) -> Agreement {
        self.tell("compare");
        self.agreement
    }

    fn finish(&self) {
        self.finished.set(self.finished.get() + 1);
    }
}

#[test]
fn twins_are_compared_until_a_stream_stops_or_differs() {
    let cases = [
        (
            Pair::new([Ok(()), Err(END)], [Ok(()), Err(END)]),
            "count compare",
        ),
        (Pair::new([Ok(())], [Err(END)]), "count"),
        (Pair::new([Err(BROKEN)], [Ok(())]), "primary count"),
        (Pair::new([Ok(())], [Err(BROKEN)]), "twin count"),
        (
            Pair {
                agreement: Agreement::Different,
                ..Pair::new([Ok(()), Ok(())], [Ok(()), Ok(())])
            },
            "count compare",
        ),
    ];
    for (pair, told) in cases {
        let work = Eventual::launch(compare(pair.clone(), 5.0));
        assert_eq!(work.outcome(), Some(&Ok(())));
        assert_eq!(pair.told(), told);
        assert_eq!(pair.finished.get(), 1);
    }
}

#[test]
fn a_cancelled_stream_ends_the_comparison_at_once() {
    let cancelled = Fault::genuine(ErrorCode::OPERATION_CANCELLED);
    let cases = [
        (Pair::new([Err(cancelled)], [Ok(())]), 1),
        (Pair::new([Ok(())], [Err(cancelled)]), 0),
    ];
    for (pair, unheard) in cases {
        let work = Eventual::launch(compare(pair.clone(), 5.0));
        assert_eq!(work.outcome(), Some(&Err(cancelled)));
        assert_eq!(pair.told(), "");
        assert_eq!(pair.twin.borrow().len(), unheard);
        assert_eq!(pair.finished.get(), 1);
    }
}

#[test]
fn an_abandoned_comparison_is_finished() {
    let pair = Pair::new([], []);
    let work = Eventual::launch(compare(pair.clone(), 5.0));
    assert_eq!(work.outcome(), None);
    assert_eq!(pair.finished.get(), 0);
    drop(work);
    assert_eq!(pair.finished.get(), 1);
}
