use std::{cell::Cell, ffi::CStr, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};

use crate::{
    identity::describe,
    scrub::{
        office::{Exam, Examinee, Office},
        undertaking::Audit,
    },
};

pub const PAUSE: f64 = 0.1;

pub fn count(counter: &Cell<i64>) {
    counter.set(counter.get() + 1);
}

pub fn is_cancelled(fault: Fault) -> bool {
    fault.code == ErrorCode::OPERATION_CANCELLED
}

pub struct Errand<O: Office> {
    pub office: O,
    pub audit: Rc<Audit>,
}

impl<O: Office> Clone for Errand<O> {
    fn clone(&self) -> Self {
        Self {
            office: self.office.clone(),
            audit: self.audit.clone(),
        }
    }
}

impl<O: Office> Errand<O> {
    pub fn identified(&self, event: Event) -> Event {
        event.detail(c"AuditID", self.audit.record.id)
    }

    pub fn typed(&self, event: Event) -> Event {
        event.detail(c"AuditType", self.audit.record.kind)
    }

    pub fn event(&self, severity: Severity, kind: &'static CStr) -> Event {
        self.typed(self.identified(Event::new(severity, kind)))
    }

    pub fn ranged(&self, event: Event) -> Event {
        self.identified(event)
            .detail(c"AuditRange", &self.audit.record.keys)
    }

    pub fn is_exhausted(&self) -> bool {
        self.audit.retries() >= self.office.rules().retries
    }

    pub async fn rest(&self) -> Result<(), Fault> {
        self.office.pause(PAUSE, Priority::DEFAULT_DELAY).await
    }

    pub async fn take_budget(&self, place: &'static str) -> Result<(), Fault> {
        self.audit.budget.take().await?;
        self.report_budget(place, "Decrease");
        Ok(())
    }

    pub fn give_back_budget(&self, place: &'static str) {
        self.audit.budget.give_back();
        self.report_budget(place, "Increase");
    }

    fn report_budget(&self, place: &'static str, change: &'static str) {
        self.office.report(
            Event::new(Severity::Debug, c"RemainingBudgetForAuditTasks")
                .unnamed()
                .detail(c"Loc", place)
                .detail(c"Ops", change)
                .detail(c"Val", i64::from(self.audit.budget.left()))
                .detail(c"AuditType", self.audit.record.kind),
        );
    }

    pub fn lend(&self, place: &'static str) -> Loan<'_, O> {
        Loan {
            errand: self,
            place,
        }
    }

    pub async fn examine(&self, server: &O::Server, exam: &Exam) -> Result<(), Fault> {
        let describe_exam = |kind| {
            let event = Event::info(kind)
                .detail(c"AuditID", exam.audit)
                .detail(c"Range", &exam.keys)
                .detail(c"AuditType", exam.kind)
                .detail(c"KeyValueStoreType", self.audit.record.engine)
                .detail(c"StorageServer", server.id())
                .detail(c"TargetServers", describe(&exam.targets));
            self.audit.tallied(event)
        };
        self.office
            .report(describe_exam(c"DDDoAuditOnStorageServerBegin"));
        count(&self.audit.issued);
        let examined = asserting(self.office.examine(server, exam)).await;
        match examined {
            Ok(()) => {
                count(&self.audit.completed);
                self.office
                    .report(describe_exam(c"DDDoAuditOnStorageServerResult"));
                self.give_back_budget("doAuditOnStorageServer");
            }
            Err(fault) if is_cancelled(fault) => {}
            Err(fault) => {
                self.office
                    .report(describe_exam(c"DDDoAuditOnStorageServerError").because(fault));
                self.give_back_budget("doAuditOnStorageServerError");
            }
        }
        examined
    }

    pub fn conclude_dispatch(
        &self,
        outcome: Result<(), Fault>,
        failed: &'static CStr,
    ) -> Result<(), Fault> {
        match outcome {
            Err(fault) if !is_cancelled(fault) => {
                self.office
                    .report(self.event(Severity::Warning, failed).because(fault));
                self.audit.note_mishap();
                Ok(())
            }
            outcome => outcome,
        }
    }
}

pub struct Loan<'a, O: Office> {
    errand: &'a Errand<O>,
    place: &'static str,
}

impl<O: Office> Loan<'_, O> {
    pub fn settle(self) {
        std::mem::forget(self);
    }
}

impl<O: Office> Drop for Loan<'_, O> {
    fn drop(&mut self) {
        self.errand.give_back_budget(self.place);
    }
}
