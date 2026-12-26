use std::{cell::Cell, rc::Rc};

use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};
use futures::future::try_join_all;

use crate::{
    database::{Blank, Database},
    identity::Id,
    jobs::Job,
    queue::whole,
    reasons::{AUDIT_CANCELLED, AUDIT_FAILED, AUDIT_MISMATCH, NOT_IMPLEMENTED},
    scrub::{
        budget::Budget,
        errand::{Errand, count, is_cancelled},
        office::{Coverage, Exam, Examinee, Office, Role, archive},
        subject::Sphere,
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    Present,
    Removed,
}

pub struct ServerSurvey<O: Office>(pub Errand<O>);

impl<O: Office> Clone for ServerSurvey<O> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<O: Office> ServerSurvey<O> {
    pub async fn dispatch(self) -> Result<(), Fault> {
        let Self(errand) = &self;
        let event = |kind| errand.event(Severity::Info, kind);
        let office = &errand.office;
        office.database().spend(Blank::Server);
        office.report(event(c"DDDispatchAuditStorageServerShardBegin"));
        let dispatched = asserting(self.visit()).await;
        if dispatched.is_ok() {
            office.report(event(c"DDDispatchAuditStorageServerShardEnd"));
        }
        errand.conclude_dispatch(dispatched, c"DDDispatchAuditStorageServerShardError")
    }

    async fn visit(&self) -> Result<(), Fault> {
        let Self(errand) = self;
        let servers = errand.office.servers().await?;
        for server in servers.into_iter().filter(is_storage) {
            errand.audit.budget.available().await?;
            errand.audit.crew.add(self.clone().schedule(server));
            errand.rest().await?;
        }
        Ok(())
    }

    async fn schedule(self, server: O::Server) -> Result<(), Fault> {
        let Self(errand) = &self;
        let (office, audit) = (&errand.office, &errand.audit);
        let issued = Cell::new(0);
        let event = |kind| {
            let event = Event::info(kind).detail(c"ServerID", server.id());
            errand.typed(errand.identified(event))
        };
        office.report(event(c"DDScheduleAuditStorageShardOnServerBegin"));
        let examined = asserting(self.cover(&server, &issued)).await;
        let tallied = |event: Event| event.detail(c"IssuedDoAuditCount", issued.get());
        match examined {
            Ok(()) => {
                office.report(tallied(event(c"DDScheduleAuditStorageShardOnServerEnd")));
                Ok(())
            }
            Err(fault) if is_cancelled(fault) => Err(fault),
            Err(fault) => {
                let failed = c"DDScheduleAuditStorageShardOnServerError";
                office.report(tallied(errand.event(Severity::Info, failed)).because(fault));
                match fault.code {
                    NOT_IMPLEMENTED | AUDIT_CANCELLED => Err(fault),
                    AUDIT_MISMATCH => {
                        audit.note_mismatch();
                        Ok(())
                    }
                    _ if errand.is_exhausted() => Err(Fault::genuine(AUDIT_FAILED)),
                    _ => {
                        if self.fate(&server, fault).await? == Fate::Present {
                            audit.count_retry();
                            audit.crew.add(self.clone().schedule(server));
                        }
                        Ok(())
                    }
                }
            }
        }
    }

    async fn fate(&self, server: &O::Server, fault: Fault) -> Result<Fate, Fault> {
        match fault.code {
            AUDIT_FAILED => Ok(Fate::Present),
            _ => match archive(&self.0.office).is_removed(server.id()).await {
                Ok(true) => Ok(Fate::Removed),
                Err(fault) if is_cancelled(fault) => Err(fault),
                Ok(false) | Err(_) => Ok(Fate::Present),
            },
        }
    }

    async fn cover(&self, server: &O::Server, issued: &Cell<i64>) -> Result<(), Fault> {
        let Self(errand) = self;
        let (office, audit) = (&errand.office, &errand.audit);
        let mut rest = whole();
        while !rest.is_empty() {
            let sphere = Sphere::On(server.id());
            let subject = audit.record.subject();
            let stretches = archive(office).progress(subject, sphere, &rest).await?;
            let covered = stretches.last().expect("progress covers some keys");
            let next = rest.since(covered.keys.end());
            let event = Event::info(c"DDScheduleAuditStorageShardOnServerDispatch")
                .detail(c"ServerID", server.id());
            let event = errand.identified(event).detail(c"CurrentRange", &rest);
            office.report(
                errand
                    .typed(event)
                    .detail(c"NextBegin", covered.keys.end())
                    .detail(c"RangeEnd", rest.end()),
            );
            for stretch in &stretches {
                if let Some(keys) = audit.unexamined(stretch) {
                    errand
                        .take_budget("scheduleAuditStorageShardOnServer")
                        .await?;
                    count(issued);
                    let exam = Exam {
                        audit: audit.record.id,
                        owner: office.id(),
                        kind: audit.record.kind,
                        keys,
                        targets: Vec::new(),
                    };
                    errand.examine(server, &exam).await?;
                }
            }
            errand.rest().await?;
            rest = next;
        }
        Ok(())
    }

    pub async fn coverage(&self) -> Result<Coverage, Fault> {
        let Self(errand) = self;
        let (office, audit) = (&errand.office, &errand.audit);
        let event = |kind| Event::new(Severity::Debug, kind).unnamed();
        let servers = office.servers().await?;
        let budget = Rc::new(Budget::new(office.rules().tasks));
        office.report(
            event(c"CheckAuditProgressCompleteForSSShardStart")
                .detail(c"TotalSS", servers.len())
                .detail(c"InitBudget", i64::from(budget.left())),
        );
        let mut checks = Vec::with_capacity(servers.len());
        for server in servers {
            let id = server.id();
            let known = audit.examined.borrow().contains(&id);
            match (known, server.role()) {
                (true, _) => office.report(
                    event(c"CheckAuditProgressCompleteForSSShardSkipCheck").detail(c"ServerId", id),
                ),
                (false, Role::Twin) => {}
                (false, Role::Storage) => {
                    budget.take().await?;
                    office.report(
                        event(c"CheckAuditProgressCompleteForSSShardBudget")
                            .detail(c"RemainingBudget", i64::from(budget.left()))
                            .detail(c"ServerId", id),
                    );
                    let (office, budget) = (office.clone(), budget.clone());
                    let subject = audit.record.subject();
                    checks.push(Check {
                        server: id,
                        coverage: Job::start(async move {
                            let keys = whole();
                            let coverage = archive(&office)
                                .coverage(subject, Sphere::On(id), &keys)
                                .await;
                            budget.give_back();
                            coverage
                        }),
                    });
                }
            }
        }
        let mut whole = Coverage::Complete;
        let outcomes = checks.iter().map(|check| check.coverage.outcome());
        let coverages = try_join_all(outcomes).await?;
        for (Check { server, .. }, coverage) in checks.iter().zip(coverages) {
            office.report(
                event(c"CheckAuditProgressCompleteForSSShardRes")
                    .detail(c"AuditState", audit.state().to_string())
                    .detail(c"ServerId", *server)
                    .detail(c"Finish", coverage as i64),
            );
            match coverage {
                Coverage::Complete => {
                    audit.examined.borrow_mut().insert(*server);
                }
                Coverage::Partial => whole = Coverage::Partial,
            }
        }
        Ok(whole)
    }
}

struct Check {
    server: Id,
    coverage: Job<Coverage>,
}

fn is_storage<S: Examinee>(server: &S) -> bool {
    server.role() == Role::Storage
}
