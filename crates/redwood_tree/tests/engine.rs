use std::{cell::RefCell, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_redwood_tree::engine::{Health, Inspection, Retirement, retire_engine};
use crustacean_runtime::{
    fault::{Fault, Origin},
    host::Operation,
};
use futures::{FutureExt, future::ready};

#[derive(Clone)]
struct Store {
    inspection: Inspection,
    health: Health,
    audit: Result<(), Fault>,
    steps: Rc<RefCell<Vec<&'static str>>>,
}

impl Store {
    fn new(inspection: Inspection) -> Self {
        Self {
            inspection,
            health: Health::Sound,
            audit: Ok(()),
            steps: Rc::default(),
        }
    }
    fn note(&self, step: &'static str) {
        self.steps.borrow_mut().push(step);
    }
}

impl Retirement for Store {
    fn begin(&self) {
        self.note("begin");
    }
    fn inspection(&self) -> Inspection {
        self.inspection
    }
    fn last_commit(&self) -> Operation<()> {
        self.note("commit");
        ready(Ok(())).boxed_local()
    }
    fn forget_commit(&self) {
        self.note("forget");
    }
    fn health(&self) -> Health {
        self.health
    }
    fn clear_and_audit(&self) -> Operation<()> {
        self.note("audit");
        ready(self.audit).boxed_local()
    }
    fn dismiss_users(&self) {
        self.note("dismiss");
    }
    fn close_tree(&self) -> Operation<()> {
        self.note("close");
        ready(Ok(())).boxed_local()
    }
    fn finish(&self) {
        self.note("finish");
    }
}

fn retire(store: Store) -> (Result<(), Fault>, Vec<&'static str>) {
    let steps = store.steps.clone();
    let outcome = retire_engine(store).now_or_never().unwrap();
    (outcome, steps.take())
}

#[test]
fn a_store_is_only_audited_when_an_inspection_is_due() {
    let ending = ["dismiss", "close", "finish"];
    let steps = |store| retire(store).1;
    assert_eq!(
        steps(Store::new(Inspection::Waived)),
        [&["begin", "forget"], &ending[..]].concat()
    );
    let due = Store::new(Inspection::Due);
    assert_eq!(
        steps(due.clone()),
        [&["begin", "commit", "audit"], &ending[..]].concat()
    );
    let failed = Store {
        health: Health::Failed,
        steps: Rc::default(),
        ..due
    };
    assert_eq!(steps(failed), [&["begin", "commit"], &ending[..]].concat());
}

#[test]
fn an_audit_may_only_fail_for_an_injected_fault_or_a_foreign_encoding() {
    let audited = |code, origin| {
        retire(Store {
            audit: Err(Fault { code, origin }),
            ..Store::new(Inspection::Due)
        })
    };
    let excused = [
        audited(ErrorCode::IO_ERROR, Origin::Injected),
        audited(ErrorCode::UNEXPECTED_ENCODING_TYPE, Origin::Genuine),
    ];
    assert!(excused.iter().all(|(outcome, _)| outcome.is_ok()));
    let (outcome, steps) = audited(ErrorCode::IO_ERROR, Origin::Genuine);
    assert_eq!(outcome, Err(Fault::INTERNAL));
    assert_eq!(steps, ["begin", "commit", "audit"]);
}
