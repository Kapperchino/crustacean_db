#[path = "bench/mod.rs"]
mod bench;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bench::Bench;
use crustacean_cluster_controller::{
    audit::{Audit, AuditDesk, Distributor, conduct, receive_audits},
    news::{Knowledge, Subscription, deliver},
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Operation, Setting},
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

#[derive(Clone)]
struct Reader {
    bench: Bench,
    changes: Rc<Cell<usize>>,
    useless: usize,
    delivered: Rc<Cell<usize>>,
}

fn reader(naps: usize, changes: usize, useless: usize) -> Reader {
    Reader {
        bench: Bench::seeded(1, Setting::Real).resting(naps),
        changes: Rc::new(Cell::new(changes)),
        useless,
        delivered: Rc::default(),
    }
}

impl Subscription for Reader {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn knowledge(&self) -> Knowledge {
        match self.changes.get() < self.useless {
            true => Knowledge::Outdated,
            false => Knowledge::Current,
        }
    }

    fn change(&self) -> Operation<()> {
        let left = self.changes.get();
        match left {
            0 => pending().boxed_local(),
            _ => {
                self.changes.set(left - 1);
                ready(Ok(())).boxed_local()
            }
        }
    }

    fn deliver(&self) {
        self.delivered.set(self.delivered.get() + 1);
    }
}

#[test]
fn news_comes_with_a_change_or_when_patience_ends() {
    let changed = reader(9, 3, 2);
    assert_eq!(deliver(changed.clone(), 1.0).now_or_never(), Some(Ok(())));
    assert_eq!((changed.changes.get(), changed.delivered.get()), (1, 1));
    let expired = reader(1, 0, 0);
    assert_eq!(deliver(expired.clone(), 1.0).now_or_never(), Some(Ok(())));
    assert_eq!(expired.delivered.get(), 1);
}

#[derive(Clone)]
struct Work {
    waits: Rc<Cell<usize>>,
    performed: Result<(), Fault>,
    deeds: Rc<RefCell<Vec<&'static str>>>,
}

impl Work {
    fn note(&self, deed: &'static str) {
        self.deeds.borrow_mut().push(deed);
    }
}

impl Audit for Work {
    fn distributor(&self) -> Distributor {
        match self.waits.get() {
            0 => Distributor::Serving,
            _ => Distributor::Awaited,
        }
    }

    fn change(&self) -> Operation<()> {
        self.waits.set(self.waits.get() - 1);
        ready(Ok(())).boxed_local()
    }

    fn begin(&self) {
        self.note("began");
    }

    fn perform(&self) -> Operation<()> {
        ready(self.performed).boxed_local()
    }

    fn conclude(&self) -> Result<(), Fault> {
        self.note("concluded");
        Ok(())
    }

    fn fail(&self, _fault: Fault) {
        self.note("failed");
    }
}

fn conducted(performed: Result<(), Fault>) -> Vec<&'static str> {
    let work = Work {
        waits: Rc::new(Cell::new(2)),
        performed,
        deeds: Rc::default(),
    };
    assert_eq!(conduct(work.clone()).now_or_never(), Some(Ok(())));
    work.deeds.take()
}

#[test]
fn an_audit_waits_for_a_distributor_and_always_answers() {
    assert_eq!(conducted(Ok(())), ["began", "concluded"]);
    let broken = Fault::genuine(ErrorCode::BROKEN_PROMISE);
    assert_eq!(conducted(Err(broken)), ["began", "failed"]);
}

struct Desk(Cell<usize>);

impl AuditDesk for Desk {
    fn request(&self) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }

    fn acknowledge(&self) {
        self.0.set(self.0.get() + 1);
    }

    fn accept(&self) -> Result<(), Fault> {
        match self.0.get() {
            3 => Err(Fault::INTERNAL),
            _ => Ok(()),
        }
    }
}

#[test]
fn a_refused_request_ends_the_desk() {
    let ended = receive_audits(Desk(Cell::new(0))).now_or_never();
    assert_eq!(ended, Some(Err(Fault::INTERNAL)));
}
