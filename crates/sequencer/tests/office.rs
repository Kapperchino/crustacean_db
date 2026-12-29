use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_bench::{bench::Bench, dice::Dice};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_sequencer::office::{Call, Controller, Deadline, MasterOffice, Tenure, hold_office};
use futures::{
    FutureExt,
    future::{pending, ready},
};

struct Building {
    journal: RefCell<Vec<String>>,
    controllers: RefCell<VecDeque<Controller>>,
    deadline: Cell<Deadline>,
    tenures: RefCell<VecDeque<Tenure>>,
    failure: Cell<Option<Fault>>,
}

impl Default for Building {
    fn default() -> Self {
        Self {
            journal: RefCell::default(),
            controllers: RefCell::new([Controller::Agreed].into()),
            deadline: Cell::new(Deadline::Ahead),
            tenures: RefCell::default(),
            failure: Cell::default(),
        }
    }
}

struct Office(Bench, Rc<Building>);

impl Office {
    fn note(&self, note: impl Into<String>) {
        self.1.journal.borrow_mut().push(note.into());
    }
}

impl MasterOffice for Office {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.0
    }
    fn controller(&self) -> Controller {
        self.1.controllers.borrow_mut().pop_front().unwrap()
    }
    fn controller_news(&self) -> Operation<()> {
        self.note("news");
        ready(Ok(())).boxed_local()
    }
    fn deadline(&self) -> Deadline {
        self.1.deadline.get()
    }
    fn report_overdue(&self) {
        self.note("overdue");
    }
    fn enter(&self) {
        self.note("enter");
    }
    fn listen(&self, call: Call) -> Operation<()> {
        let is_heard = match call {
            Call::News => !self.1.tenures.borrow().is_empty(),
            Call::Failure => self.1.failure.get().is_some(),
        };
        match (is_heard, call) {
            (false, _) => pending().boxed_local(),
            (true, Call::News) => ready(Ok(())).boxed_local(),
            (true, Call::Failure) => ready(Err(self.1.failure.get().unwrap())).boxed_local(),
        }
    }
    fn follow_news(&self) {
        self.note("follow");
    }
    fn tenure(&self) -> Tenure {
        self.1.tenures.borrow_mut().pop_front().unwrap()
    }
    fn report_replaced(&self) {
        self.note("replaced");
    }
    fn forget_queued(&self) {
        self.note("forget");
    }
    fn report_end(&self, fault: &Fault) {
        self.note(format!("end {}", fault.code.0));
    }
}

fn outcome(building: &Rc<Building>) -> (Option<Result<(), Fault>>, Vec<String>) {
    let bench = Bench::new(Dice::seeded(3));
    let mut life = hold_office(Office(bench.clone(), building.clone())).boxed_local();
    let early = (&mut life).now_or_never();
    let ended = early.or_else(|| {
        bench.run_for(10.0);
        life.now_or_never()
    });
    (ended, building.journal.take())
}

#[test]
fn a_master_waits_for_its_controller() {
    let building = Rc::new(Building {
        controllers: RefCell::new([Controller::Unknown, Controller::Agreed].into()),
        ..Building::default()
    });
    assert_eq!(
        outcome(&building),
        (None, vec!["news".into(), "enter".into()])
    );
}

#[test]
fn a_master_without_controller_gives_up_in_time() {
    let building = Rc::new(Building {
        controllers: RefCell::new([Controller::Unknown].into()),
        deadline: Cell::new(Deadline::Passed),
        ..Building::default()
    });
    let expected = vec!["news".to_owned(), "overdue".to_owned()];
    assert_eq!(outcome(&building), (Some(Ok(())), expected));
}

#[test]
fn a_replaced_master_ends_quietly() {
    let building = Rc::<Building>::default();
    building
        .tenures
        .borrow_mut()
        .extend([Tenure::Current, Tenure::Replaced]);
    let (ended, journal) = outcome(&building);
    assert_eq!(ended, Some(Ok(())));
    let expected = [
        "enter", "follow", "follow", "replaced", "forget", "end 1202",
    ];
    assert_eq!(journal, expected);
}

#[test]
fn only_a_known_failure_is_kept_from_the_worker() {
    let failing = |code| {
        let fault = Fault::genuine(code);
        let building = Rc::new(Building {
            failure: Cell::new(Some(fault)),
            ..Building::default()
        });
        (outcome(&building), fault)
    };
    let ((ended, journal), _) = failing(ErrorCode::TLOG_FAILED);
    assert_eq!(ended, Some(Ok(())));
    assert_eq!(journal, ["enter", "forget", "end 1205"]);
    let ((ended, journal), fault) = failing(ErrorCode::IO_ERROR);
    assert_eq!(ended, Some(Err(fault)));
    assert_eq!(journal, ["enter", "forget"]);
}
