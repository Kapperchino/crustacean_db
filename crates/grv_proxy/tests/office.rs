use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::error::ErrorCode;
use crustacean_grv_proxy::{
    office::{Call, ProxyOffice, Readiness, hold_office},
    tenure::Standing,
};
use crustacean_runtime::{fault::Fault, host::Operation, trigger::Trigger};
use futures::{
    FutureExt,
    future::{pending, ready},
};

struct Building {
    journal: RefCell<Vec<String>>,
    news: Trigger,
    readiness: Cell<Readiness>,
    standing: Cell<Standing>,
    failure: Cell<Option<Fault>>,
}

impl Default for Building {
    fn default() -> Self {
        Self {
            journal: RefCell::default(),
            news: Trigger::default(),
            readiness: Cell::new(Readiness::Ready),
            standing: Cell::new(Standing::Serving),
            failure: Cell::default(),
        }
    }
}

struct Office(Rc<Building>);

impl Office {
    fn note(&self, note: impl Into<String>) {
        self.0.journal.borrow_mut().push(note.into());
    }
}

impl ProxyOffice for Office {
    fn enter(&self) {
        self.note("enter");
    }
    fn leave(&self) {
        self.note("leave");
    }
    fn readiness(&self) -> Readiness {
        self.0.readiness.get()
    }
    fn news(&self) -> Operation<()> {
        self.0.news.next().boxed_local()
    }
    fn open(&self) -> Result<(), Fault> {
        self.note("open");
        Ok(())
    }
    fn listen(&self, call: Call) -> Operation<()> {
        match (call, self.0.failure.get()) {
            (Call::News, _) => self.0.news.next().boxed_local(),
            (Call::Failure, None) => pending().boxed_local(),
            (Call::Failure, Some(fault)) => ready(Err(fault)).boxed_local(),
        }
    }
    fn adopt_news(&self) -> Result<(), Fault> {
        self.note("adopt");
        Ok(())
    }
    fn standing(&self) -> Standing {
        self.0.standing.get()
    }
    fn report_end(&self, fault: &Fault) {
        self.note(format!("end {}", fault.code.0));
    }
}

#[test]
fn a_proxy_adopts_news_until_it_is_removed() {
    let building = Rc::<Building>::default();
    let mut life = hold_office(Office(building.clone())).boxed_local();
    assert!((&mut life).now_or_never().is_none());
    building.news.fire();
    assert!((&mut life).now_or_never().is_none());
    assert_eq!(building.journal.take(), ["enter", "open", "adopt"]);
    building.standing.set(Standing::Removed);
    building.news.fire();
    assert_eq!((&mut life).now_or_never(), Some(Ok(())));
    drop(life);
    assert_eq!(building.journal.take(), ["adopt", "end 1202", "leave"]);
}

#[test]
fn a_cancelled_proxy_reports_before_it_leaves() {
    let building = Rc::<Building>::default();
    let mut life = hold_office(Office(building.clone())).boxed_local();
    assert!((&mut life).now_or_never().is_none());
    drop(life);
    let expected = ["enter", "open", "end 1101", "leave"];
    assert_eq!(building.journal.take(), expected);
}

#[test]
fn unexpected_failures_reach_the_worker_and_broken_promises_are_a_mistake() {
    let ended = |code| {
        let building = Rc::<Building>::default();
        building.failure.set(Some(Fault::genuine(code)));
        hold_office(Office(building)).now_or_never()
    };
    assert_eq!(ended(ErrorCode::TLOG_FAILED), Some(Ok(())));
    let fault = Fault::genuine(ErrorCode::IO_ERROR);
    assert_eq!(ended(ErrorCode::IO_ERROR), Some(Err(fault)));
    assert_eq!(ended(ErrorCode::BROKEN_PROMISE), Some(Err(Fault::INTERNAL)));
}
