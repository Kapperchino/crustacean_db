use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Setting},
    permits::{Permit, Permits},
    priority::Priority,
    promise::Promise,
};
use futures::FutureExt;

use crate::{
    identity::Id,
    jobs::Job,
    lease::Lease,
    partition::covers,
    queue::whole,
    reasons::{
        AUDIT_CANCELLED, AUDIT_FAILED, AUDIT_LIMIT_EXCEEDED, AUDIT_NOT_CANCELLED,
        AUDIT_NOT_RECORDED, AUDIT_OUTDATED, MOVE_KEYS_CONFLICT, NOT_IMPLEMENTED, OPERATION_FAILED,
        RETRY,
    },
    scrub::{
        errand::{Errand, PAUSE, is_cancelled},
        locations::LocationSurvey,
        office::{Coverage, Office, archive},
        record::{Engine, Kind, Phase, Record},
        registry::Registry,
        replicas::ReplicaSurvey,
        servers::ServerSurvey,
        subject::{Sphere, Subject},
        undertaking::{Audit, Fact, Finding, History, Occasion},
    },
};

const COIN: f64 = 0.5;

const SCHEDULED: &[Fact] = &[
    Fact::Occasion,
    Fact::Identity,
    Fact::Keys,
    Fact::Kind,
    Fact::Generation,
    Fact::Retries,
];
const WORKED: &[Fact] = &[
    Fact::Identity,
    Fact::Keys,
    Fact::Kind,
    Fact::Generation,
    Fact::Retries,
];
const REPEATED: &[Fact] = &[Fact::Identity, Fact::Retries, Fact::Kind];
const CONCLUDED: &[Fact] = &[Fact::Occasion, Fact::State, Fact::Generation, Fact::Retries];
const ENDED: &[Fact] = &[
    Fact::Occasion,
    Fact::Identity,
    Fact::Kind,
    Fact::Keys,
    Fact::Generation,
    Fact::Retries,
];
const STUMBLED: &[Fact] = &[
    Fact::Occasion,
    Fact::Identity,
    Fact::Generation,
    Fact::Retries,
    Fact::Kind,
    Fact::Keys,
];
const RESTARTED: &[Fact] = &[Fact::Identity, Fact::Kind, Fact::Generation, Fact::Retries];
const FAILED: &[Fact] = &[
    Fact::Occasion,
    Fact::Identity,
    Fact::Kind,
    Fact::Generation,
    Fact::Retries,
    Fact::State,
];

pub type Answer = Box<dyn FnOnce(Result<Id, Fault>)>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Order {
    pub kind: Kind,
    pub keys: KeyRange,
    pub engine: Engine,
}

impl Order {
    fn typed(&self, event: Event) -> Event {
        event
            .detail(c"AuditType", self.kind)
            .detail(c"KeyValueStoreType", self.engine)
    }

    fn detailed(&self, event: Event) -> Event {
        self.typed(event).detail(c"Range", &self.keys)
    }

    fn attempted(&self, event: Event, retries: i32) -> Event {
        self.detailed(event.detail(c"RetryCount", i64::from(retries)))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Opening {
    Closed,
    Opened,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Response {
    Retry,
    Restart,
    Refuse(Fault),
}

struct Room<O: Office> {
    office: O,
    ongoing: RefCell<BTreeMap<Kind, BTreeMap<Id, Rc<Audit>>>>,
    turns: BTreeMap<Kind, Rc<Permits<O>>>,
    resumed: Promise<()>,
    opening: Cell<Opening>,
}

pub struct Desk<O: Office>(Rc<Room<O>>);

impl<O: Office> Clone for Desk<O> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<O: Office> Desk<O> {
    pub fn new(office: O) -> Self {
        let turns = Kind::ALL.map(|kind| (kind, Permits::new(office.clone(), 1)));
        Self(Rc::new(Room {
            office,
            ongoing: RefCell::default(),
            turns: BTreeMap::from(turns),
            resumed: Promise::default(),
            opening: Cell::new(Opening::Closed),
        }))
    }

    pub fn office(&self) -> &O {
        &self.0.office
    }

    pub fn dismiss(&self) {
        let ongoing = self.0.ongoing.take();
        let audits = ongoing.values().flat_map(BTreeMap::values);
        audits.for_each(|audit| audit.cancel());
    }

    pub fn open(&self) -> Opening {
        self.0.opening.replace(Opening::Opened)
    }

    pub async fn resume(self) -> Result<(), Fault> {
        let office = &self.0.office;
        let records = Registry::held(office, office.lease()).resume().await?;
        let running = records
            .iter()
            .take_while(|record| record.phase == Phase::Running);
        running
            .filter(|record| self.find(record.kind, record.id).is_none())
            .for_each(|record| {
                self.run(record.clone(), Occasion::Resume, History::default());
                office.report(
                    Event::info(c"AuditStorageResumed")
                        .detail(c"AuditID", record.id)
                        .detail(c"AuditType", record.kind)
                        .detail(c"AuditState", record.to_string()),
                );
            });
        records
            .iter()
            .find(|record| record.phase != Phase::Running)
            .into_iter()
            .for_each(|record| {
                let severity = match office.setting() {
                    Setting::Simulated => Severity::Error,
                    Setting::Real => Severity::Alarm,
                };
                office.report(
                    Event::new(severity, c"WrongAuditStateToResume")
                        .unnamed()
                        .detail(c"AuditState", record.to_string()),
                );
            });
        self.0.resumed.settle(Ok(()));
        Ok(())
    }

    fn find(&self, kind: Kind, id: Id) -> Option<Rc<Audit>> {
        self.0.ongoing.borrow().get(&kind)?.get(&id).cloned()
    }

    fn of_kind(&self, kind: Kind) -> Vec<Rc<Audit>> {
        let ongoing = self.0.ongoing.borrow();
        let audits = ongoing.get(&kind).into_iter();
        audits.flat_map(BTreeMap::values).cloned().collect()
    }

    fn report_change(&self, change: &'static str, kind: Kind, id: Id) {
        self.0.office.report(
            Event::new(Severity::Debug, c"AuditMapOps")
                .detail(c"Ops", change)
                .detail(c"AuditType", kind)
                .detail(c"AuditID", id),
        );
    }

    fn register(&self, audit: Rc<Audit>) {
        let Record { kind, id, .. } = audit.record;
        self.report_change("addAuditToAuditMap", kind, id);
        let previous = {
            let mut ongoing = self.0.ongoing.borrow_mut();
            ongoing.entry(kind).or_default().insert(id, audit)
        };
        assert!(previous.is_none(), "an audit runs once at a time");
    }

    fn remove(&self, kind: Kind, id: Id) {
        let audit = self.find(kind, id).expect("the audit is ongoing");
        audit.cancel();
        let removed = {
            let mut ongoing = self.0.ongoing.borrow_mut();
            ongoing.entry(kind).or_default().remove(&id)
        };
        drop(removed);
        self.report_change("removeAuditFromAuditMap", kind, id);
    }

    fn run(&self, record: Record, occasion: Occasion, history: History) {
        let office = &self.0.office;
        office.report(
            Event::new(Severity::Debug, c"DDRunAuditStorage")
                .detail(c"AuditState", record.to_string())
                .detail(c"Context", occasion),
        );
        let owned = Record {
            owner: office.id(),
            ..record
        };
        let tasks = office.rules().tasks;
        let audit = Rc::new(Audit::new(owned, occasion, history, tasks));
        self.register(audit.clone());
        let desk = self.clone();
        let overseen = audit.clone();
        audit.oversee(Job::start(async move { desk.oversee(overseen).await }));
    }

    async fn oversee(self, audit: Rc<Audit>) -> Result<(), Fault> {
        let lease = self.0.office.lease();
        self.report_change("getAuditFromAuditMap", audit.record.kind, audit.record.id);
        let office = &self.0.office;
        self.dispatch(&audit);
        office.report(audit.recounted(Event::info(c"DDAuditStorageCoreScheduled"), SCHEDULED));
        let mention = |kind| {
            office.mention(Event::new(Severity::Verbose, kind), |event| {
                audit.recounted(event, CONCLUDED)
            });
        };
        let concluded = async {
            let phase = self.conclusion(&audit).await?;
            let concluded = audit.conclude(phase);
            mention(c"DDAuditStorageCoreCompleteAudit");
            Registry::held(office, lease)
                .save(&concluded, c"AuditStorageCore")
                .await
        };
        match asserting(concluded).await {
            Ok(()) => {
                mention(c"DDAuditStorageCoreSetResult");
                self.remove(audit.record.kind, audit.record.id);
                office.report(audit.recounted(Event::info(c"DDAuditStorageCoreEnd"), ENDED));
                Ok(())
            }
            Err(fault) if is_cancelled(fault) => Err(fault),
            Err(fault) => {
                let event = Event::info(c"DDAuditStorageCoreError").because(fault);
                office.report(audit.recounted(event, STUMBLED));
                let retries_left = audit.retries() < office.rules().retries;
                match fault.code {
                    MOVE_KEYS_CONFLICT => {
                        self.remove(audit.record.kind, audit.record.id);
                        Ok(())
                    }
                    AUDIT_OUTDATED | AUDIT_CANCELLED => Ok(()),
                    code if retries_left && code != NOT_IMPLEMENTED => self.retry(&audit).await,
                    _ => {
                        let failed = audit.conclude(Phase::Failed);
                        let saved = Registry::held(office, lease)
                            .save(&failed, c"AuditStorageCoreError")
                            .await;
                        let warning =
                            |kind| audit.recounted(Event::new(Severity::Warning, kind), FAILED);
                        office.report(match saved {
                            Ok(()) => warning(c"DDAuditStorageCoreSetAuditFailed"),
                            Err(fault) => {
                                warning(c"DDAuditStorageCoreErrorWhenSetAuditFailed").because(fault)
                            }
                        });
                        self.remove(audit.record.kind, audit.record.id);
                        Ok(())
                    }
                }
            }
        }
    }

    fn dispatch(&self, audit: &Rc<Audit>) {
        let office = &self.0.office;
        let Record { id, kind, keys, .. } = &audit.record;
        office.report(
            Event::info(c"DDLoadAndDispatchAudit")
                .detail(c"AuditID", *id)
                .detail(c"AuditType", *kind)
                .detail(c"AuditRange", keys),
        );
        let errand = Errand {
            office: office.clone(),
            audit: audit.clone(),
        };
        match kind {
            Kind::Regions | Kind::Replicas => audit.crew.add(ReplicaSurvey(errand).dispatch()),
            Kind::Locations => audit.crew.add(LocationSurvey(errand).dispatch(whole())),
            Kind::Servers => audit.crew.add(ServerSurvey(errand).dispatch()),
        }
    }

    async fn conclusion(&self, audit: &Rc<Audit>) -> Result<Phase, Fault> {
        let office = &self.0.office;
        audit.crew.finished().await?;
        let complete = Event::info(c"DDAuditStorageCoreAllActorsComplete");
        office.report(
            audit
                .recounted(complete, WORKED)
                .detail(c"DDDoAuditTasksIssued", audit.issued.get())
                .detail(c"DDDoAuditTasksComplete", audit.completed.get())
                .detail(c"DDDoAuditTasksSkipped", audit.skipped.get()),
        );
        let again = |reason: &'static str| {
            let event = Event::info(c"DDAuditStorageCoreRetry").detail(c"Reason", reason);
            office.report(audit.recounted(event, REPEATED));
            Err(Fault::genuine(RETRY))
        };
        match audit.finding() {
            Finding::Mismatch => Ok(Phase::Mismatched),
            Finding::Mishap => again("AuditStorageAnyChildFailed"),
            Finding::Sound => {
                let archive = archive(office);
                let covered = |keys| {
                    let subject = audit.record.subject();
                    archive.coverage(subject, Sphere::Everywhere, keys, || {})
                };
                let (coverage, reason) = match audit.record.kind {
                    Kind::Regions | Kind::Replicas => {
                        (covered(&audit.record.keys).await?, "AuditReplicaNotFinish")
                    }
                    Kind::Locations => (covered(&whole()).await?, "AuditLocationMetadataNotFinish"),
                    Kind::Servers => {
                        let survey = ServerSurvey(Errand {
                            office: office.clone(),
                            audit: audit.clone(),
                        });
                        (survey.coverage().await?, "AuditSSShardNotFinish")
                    }
                };
                match coverage {
                    Coverage::Complete => Ok(Phase::Complete),
                    Coverage::Partial => again(reason),
                }
            }
        }
    }

    async fn retry(&self, audit: &Audit) -> Result<(), Fault> {
        audit.count_retry();
        audit.crew.dismiss();
        let mention = |kind| {
            self.0
                .office
                .mention(Event::new(Severity::Verbose, kind), |event| {
                    let kept = self.find(audit.record.kind, audit.record.id).is_some();
                    audit
                        .recounted(event, RESTARTED)
                        .detail(c"Contains", i64::from(kept))
                });
        };
        mention(c"DDAuditStorageCoreRetry");
        self.rest().await?;
        mention(c"DDAuditStorageCoreRetryAfterWait");
        self.remove(audit.record.kind, audit.record.id);
        self.run(audit.record.clone(), Occasion::Retry, audit.history());
        Ok(())
    }

    async fn rest(&self) -> Result<(), Fault> {
        self.0.office.pause(PAUSE, Priority::DEFAULT_DELAY).await
    }

    async fn turn(&self, kind: Kind) -> Result<Permit<O>, Fault> {
        let turns = self.0.turns[&kind].clone();
        turns.take(1, Priority::DEFAULT_YIELD).await
    }

    pub async fn cancel(self, kind: Kind, id: Id, answer: Answer) -> Result<(), Fault> {
        let _turn = self.turn(kind).await?;
        let office = &self.0.office;
        assert!(!id.is_none(), "a cancellation names an audit");
        let event = |event: Event| event.detail(c"AuditType", kind).detail(c"AuditID", id);
        let started = Event::new(Severity::Debug, c"DDCancelAuditStorageStart");
        office.report(event(started));
        match archive(office).withdraw(Subject { kind, id }).await {
            Ok(()) => {
                if self.find(kind, id).is_some() {
                    self.remove(kind, id);
                }
                office.report(event(Event::info(c"DDCancelAuditStorageComplete")));
                answer(Ok(id));
                Ok(())
            }
            Err(fault) if is_cancelled(fault) => Err(fault),
            Err(fault) => {
                office.report(
                    Event::new(Severity::Warning, c"DDCancelAuditStorageError")
                        .because(fault)
                        .detail(c"AuditID", id)
                        .detail(c"AuditType", kind),
                );
                answer(Err(Fault::genuine(AUDIT_NOT_CANCELLED)));
                Ok(())
            }
        }
    }

    pub async fn request(self, order: Order, answer: Answer) -> Result<(), Fault> {
        let _turn = self.turn(order.kind).await?;
        match order.keys.is_empty() {
            true => {
                answer(Err(Fault::genuine(AUDIT_FAILED)));
                Ok(())
            }
            false => {
                let mut retries = 0;
                let mut attempt = self.attempt(&order, retries).await?;
                while attempt == Err(Response::Retry) {
                    retries += 1;
                    self.rest().await?;
                    attempt = self.attempt(&order, retries).await?;
                }
                match attempt {
                    Ok(id) => {
                        answer(Ok(id));
                        let kind = c"DDAuditStorageReply";
                        self.0
                            .office
                            .mention(Event::new(Severity::Verbose, kind), |event| {
                                order.attempted(event, retries).detail(c"AuditID", id)
                            });
                    }
                    Err(Response::Refuse(fault)) => answer(Err(fault)),
                    Err(Response::Restart | Response::Retry) => {
                        Err(Fault::genuine(AUDIT_FAILED))?;
                    }
                }
                Ok(())
            }
        }
    }

    async fn attempt(&self, order: &Order, retries: i32) -> Result<Result<Id, Response>, Fault> {
        let office = &self.0.office;
        let started = Event::new(Severity::Debug, c"DDAuditStorageStart");
        office.report(order.attempted(started, retries));
        match self.launch(order).await {
            Ok(id) => Ok(Ok(id)),
            Err(fault) if is_cancelled(fault) => Err(fault),
            Err(fault) => {
                let failed = Event::info(c"DDAuditStorageError").because(fault);
                office.report(order.attempted(failed, retries));
                Ok(Err(match (fault.code, office.setting()) {
                    (OPERATION_FAILED, Setting::Simulated) => Response::Restart,
                    (AUDIT_LIMIT_EXCEEDED, _) => Response::Refuse(fault),
                    (AUDIT_NOT_RECORDED, _) => Response::Refuse(Fault::genuine(AUDIT_FAILED)),
                    _ if retries < office.rules().retries => Response::Retry,
                    _ => Response::Refuse(Fault::genuine(AUDIT_FAILED)),
                }))
            }
        }
    }

    async fn launch(&self, order: &Order) -> Result<Id, Fault> {
        let office = &self.0.office;
        let lease = office.lease();
        office.report(
            order
                .typed(Event::info(c"DDAuditStorageLaunchStarts"))
                .detail(c"RequestedRange", &order.keys),
        );
        let launched = async {
            self.0.resumed.promised().await?;
            let ongoing = self.of_kind(order.kind);
            match ongoing.is_empty() {
                true => self.begin(order, lease).await,
                false => self.join(order, &ongoing),
            }
        };
        let launched = asserting(launched).await;
        launched
            .err()
            .filter(|fault| !is_cancelled(*fault))
            .into_iter()
            .for_each(|fault| {
                let failed = Event::info(c"DDAuditStorageLaunchError").because(fault);
                office.report(order.detailed(failed));
            });
        launched
    }

    fn join(&self, order: &Order, ongoing: &[Rc<Audit>]) -> Result<Id, Fault> {
        let office = &self.0.office;
        let suited = ongoing
            .iter()
            .inspect(|audit| {
                let event = Event::info(c"DDAuditStorageLaunchCheckExisting")
                    .detail(c"AuditID", audit.record.id);
                office.report(
                    order
                        .typed(event)
                        .detail(c"AuditPhase", i64::from(i32::from(audit.state().phase)))
                        .detail(c"AuditRange", &audit.record.keys)
                        .detail(c"AuditRetryTime", i64::from(audit.retries())),
                );
            })
            .find(|audit| covers(&audit.record.keys, &order.keys));
        suited
            .map(|audit| {
                office.report(
                    order
                        .typed(Event::info(c"DDAuditStorageLaunchExist"))
                        .detail(c"AuditID", audit.record.id)
                        .detail(c"RequestedRange", &order.keys)
                        .detail(c"ExistingState", audit.state().to_string()),
                );
                audit.record.id
            })
            .ok_or(Fault::genuine(AUDIT_LIMIT_EXCEEDED))
    }

    fn prune(&self, kind: Kind, latest: Id) {
        let office = self.0.office.clone();
        let pruned = async move {
            let kept = office.rules().kept;
            archive(&office).prune(kind, latest, kept).await;
            Ok(())
        };
        self.0.office.employ(pruned.boxed_local());
    }

    async fn begin(&self, order: &Order, lease: Lease) -> Result<Id, Fault> {
        let office = &self.0.office;
        let draft = Record {
            id: Id::NONE,
            owner: office.id(),
            keys: order.keys.clone(),
            kind: order.kind,
            engine: order.engine,
            phase: Phase::Running,
        };
        let kind = c"DDAuditStorageLaunchPersistNewAuditIDBefore";
        office.mention(Event::new(Severity::Verbose, kind), |event| {
            order.detailed(event)
        });
        let id = Registry::held(office, lease).begin(&draft).await?;
        self.prune(order.kind, id);
        let event = |event: Event| order.detailed(event.detail(c"AuditID", id));
        let sabotaged = office.setting() == Setting::Simulated && office.uniform() < COIN;
        match sabotaged {
            true => {
                let kind = c"DDAuditStorageLaunchInjectActorCancelWhenPersist";
                office.report(event(Event::new(Severity::Debug, kind)));
                Err(Fault::genuine(OPERATION_FAILED))
            }
            false => {
                let kept = Event::info(c"DDAuditStorageLaunchPersistNewAuditID");
                office.report(event(kept));
                if self.find(order.kind, id).is_none() {
                    let record = Record { id, ..draft };
                    self.run(record, Occasion::Launch, History::default());
                }
                Ok(id)
            }
        }
    }
}
