mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bench::Bench;
use crustacean_cluster_controller::{
    class::Fitness,
    mastership::{Mastership, Nominee, Protocol, Residence, Throne},
    office::Reply,
    refusal::Refusal,
    scene::Patience,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

#[derive(Clone)]
struct Court {
    host: Bench,
    waits: Rc<Cell<usize>>,
    nominees: Rc<RefCell<VecDeque<Nominee>>>,
    replies: Rc<RefCell<VecDeque<Option<Reply>>>>,
    crowned: Rc<Cell<usize>>,
}

const PROPER: Nominee = Nominee {
    fitness: Fitness::Best,
    residence: Residence::Elsewhere,
};
const UNFIT: Nominee = Nominee {
    fitness: Fitness::Worst,
    residence: Residence::Elsewhere,
};
const CROWDED: Nominee = Nominee {
    fitness: Fitness::Best,
    residence: Residence::Controller,
};

impl Court {
    fn new(waits: usize, nominees: &[Nominee], replies: &[Option<Reply>]) -> Self {
        Self {
            host: Bench::seeded(6, Setting::Simulated).resting(10),
            waits: Rc::new(Cell::new(waits)),
            nominees: Rc::new(RefCell::new(nominees.iter().copied().collect())),
            replies: Rc::new(RefCell::new(replies.iter().copied().collect())),
            crowned: Rc::default(),
        }
    }

    fn settle(&self) -> Option<Result<(), Fault>> {
        Mastership {
            throne: self.clone(),
            protocol: Protocol {
                expected: Fitness::Unset,
                retry: 0.5,
                spin: 1.0,
            },
        }
        .settle()
        .now_or_never()
    }
}

impl Throne for Court {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn patience(&self) -> Patience {
        let left = self.waits.get();
        self.waits.set(left.saturating_sub(1));
        match left {
            0 => Patience::Exhausted,
            _ => Patience::Waiting,
        }
    }

    fn nominate(&self) -> Result<Nominee, Fault> {
        let nominee = self.nominees.borrow_mut().pop_front();
        nominee.ok_or(Refusal::NoMoreServers.into())
    }

    fn summon(&self) -> Operation<Reply> {
        match self.replies.borrow_mut().pop_front().flatten() {
            None => pending().boxed_local(),
            Some(reply) => ready(Ok(reply)).boxed_local(),
        }
    }

    fn forced_failure(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn crown(&self) {
        self.crowned.set(self.crowned.get() + 1);
    }
}

#[test]
fn a_makeshift_master_is_only_taken_when_patience_ends() {
    let court = Court::new(2, &[UNFIT, CROWDED, UNFIT], &[Some(Reply::Accepted)]);
    assert_eq!(court.settle(), Some(Ok(())));
    assert!(court.nominees.borrow().is_empty());
    assert_eq!(court.crowned.get(), 1);
}

#[test]
fn a_silent_or_unwilling_master_is_replaced() {
    let replies = [None, Some(Reply::Declined), Some(Reply::Accepted)];
    let court = Court::new(0, &[PROPER, PROPER, PROPER], &replies);
    assert_eq!(court.settle(), Some(Ok(())));
    assert!(court.replies.borrow().is_empty());
    assert_eq!(court.crowned.get(), 1);
}

#[test]
fn a_shortage_is_left_to_the_caller() {
    let court = Court::new(0, &[], &[]);
    assert_eq!(court.settle(), Some(Err(Refusal::NoMoreServers.into())));
    assert_eq!(court.crowned.get(), 0);
}
