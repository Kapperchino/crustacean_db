mod bench;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bench::Bench;
use crustacean_cluster_controller::{
    refusal::Refusal,
    review::{Agenda, Duty, Review, Timing},
    scene::Patience,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
};
use futures::{FutureExt, future::ready};

#[derive(Clone)]
struct Meeting {
    host: Bench,
    hurried: Rc<Cell<usize>>,
    waits: Rc<Cell<usize>>,
    refused: Option<(Duty, Fault)>,
    done: Rc<RefCell<Vec<Duty>>>,
}

impl Meeting {
    fn new(naps: usize) -> Self {
        Self {
            host: Bench::seeded(9, Setting::Simulated).resting(naps),
            hurried: Rc::default(),
            waits: Rc::default(),
            refused: None,
            done: Rc::default(),
        }
    }

    fn hold(&self) -> Option<Result<(), Fault>> {
        Review {
            agenda: self.clone(),
            timing: Timing {
                interval: 0.01,
                quiet: 2.0,
            },
            duties: Duty::LOCAL,
        }
        .hold()
        .now_or_never()
    }
}

impl Agenda for Meeting {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.host
    }

    fn last_recruitment(&self) -> f64 {
        let left = self.hurried.get();
        self.hurried.set(left.saturating_sub(1));
        match left {
            0 => -10.0,
            _ => 0.0,
        }
    }

    fn patience(&self) -> Patience {
        match self.waits.get() {
            0 => Patience::Exhausted,
            _ => Patience::Waiting,
        }
    }

    fn good_time(&self) -> Operation<()> {
        self.waits.set(self.waits.get().saturating_sub(1));
        ready(Ok(())).boxed_local()
    }

    fn perform(&self, duty: Duty) -> Result<(), Fault> {
        self.done.borrow_mut().push(duty);
        let refusal = self.refused.filter(|(refused, _)| *refused == duty);
        refusal.map_or(Ok(()), |(_, fault)| Err(fault))
    }
}

#[test]
fn every_duty_is_performed_in_order_after_the_quiet_time() {
    let meeting = Meeting::new(2);
    meeting.hurried.set(2);
    meeting.waits.set(1);
    assert_eq!(meeting.hold(), Some(Ok(())));
    assert_eq!(*meeting.done.borrow(), Duty::LOCAL);
}

#[test]
fn a_shortage_ends_the_review_quietly_and_a_fault_is_reported() {
    let short = Meeting {
        refused: Some((Duty::Storage, Refusal::NoMoreServers.into())),
        ..Meeting::new(1)
    };
    assert_eq!(short.hold(), Some(Ok(())));
    assert_eq!(*short.done.borrow(), [Duty::Transactions, Duty::Storage]);
    assert_eq!(short.host.errors(), 0);
    let broken = Meeting {
        refused: Some((Duty::Storage, Fault::INTERNAL)),
        ..Meeting::new(1)
    };
    assert_eq!(broken.hold(), Some(Ok(())));
    assert_eq!(broken.host.errors(), 1);
}
