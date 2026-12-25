use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation, Setting},
    priority::Priority,
};
use crustacean_wire::uid::Uid;

use crate::interruption::Interruption;

const COORDINATOR: &str = "coord";
const STORAGE: &str = "storage";

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Snapshot {
    pub id: Uid,
    pub role: String,
}

impl Snapshot {
    fn named(&self, event: Event) -> Event {
        event
            .detail(c"SnapUID", self.id.to_string())
            .detail(c"Role", self.role.clone())
    }
}

pub trait Caller {
    fn reply(self, outcome: Result<(), Fault>);
}

pub trait Copier {
    fn copy(&self, snapshot: &Snapshot, payload: &str, folder: &str) -> Operation<i64>;
    fn print_storage_versions(&self);
}

pub struct Folders {
    pub data: String,
    pub coordination: String,
}

impl Folders {
    fn of(&self, snapshot: &Snapshot) -> &str {
        match snapshot.role.as_str() {
            COORDINATOR => &self.coordination,
            _ => &self.data,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Reception {
    Finished,
    Ongoing,
    Started,
}

struct Ongoing<C> {
    payload: String,
    caller: C,
}

struct Previous {
    snapshot: Snapshot,
    time: f64,
}

pub struct Snapshots<H, W, C> {
    host: H,
    copier: W,
    folders: Folders,
    gap: f64,
    ongoing: RefCell<BTreeMap<Snapshot, Ongoing<C>>>,
    finished: RefCell<BTreeMap<Snapshot, Result<(), Fault>>>,
    previous: Cell<Option<Previous>>,
}

fn about(event: Event) -> Event {
    event.by(Reporter::Nobody)
}

fn failure(fault: Fault) -> Event {
    about(Event::info(c"ExecHelperError").because(fault))
}

impl<H: Host, W: Copier, C: Caller> Snapshots<H, W, C> {
    pub fn new(host: H, copier: W, folders: Folders, gap: f64) -> Self {
        Self {
            host,
            copier,
            folders,
            gap,
            ongoing: RefCell::default(),
            finished: RefCell::default(),
            previous: Cell::default(),
        }
    }

    fn progress(&self, snapshot: &Snapshot) -> Reception {
        match self.finished.borrow().contains_key(snapshot) {
            true => Reception::Finished,
            false if self.ongoing.borrow().contains_key(snapshot) => Reception::Ongoing,
            false => Reception::Started,
        }
    }

    pub fn receive(
        &self,
        snapshot: &Snapshot,
        payload: String,
        caller: C,
    ) -> Result<Reception, Fault> {
        let progress = self.progress(snapshot);
        match progress {
            Reception::Finished => self.repeat(snapshot, caller)?,
            Reception::Ongoing => self.replace(snapshot, Ongoing { payload, caller })?,
            Reception::Started => self.begin(snapshot, Ongoing { payload, caller }),
        }
        Ok(progress)
    }

    fn repeat(&self, snapshot: &Snapshot, caller: C) -> Result<(), Fault> {
        let outcome = self
            .finished
            .borrow()
            .get(snapshot)
            .copied()
            .ok_or_else(|| Fault::violated("a finished snapshot has a result"))?;
        caller.reply(outcome);
        let code = outcome.map_or_else(|fault| fault.code, |()| ErrorCode::SUCCESS);
        let retried = snapshot.named(Event::info(c"RetryFinishedWorkerSnapRequest"));
        self.host
            .report(about(retried).detail(c"Result", i64::from(code.0)));
        Ok(())
    }

    fn replace(&self, snapshot: &Snapshot, latest: Ongoing<C>) -> Result<(), Fault> {
        let retried = snapshot.named(Event::info(c"RetryOngoingWorkerSnapRequest"));
        self.host.report(about(retried));
        let replaced = self
            .ongoing
            .borrow_mut()
            .remove(snapshot)
            .filter(|replaced| replaced.payload == latest.payload)
            .ok_or_else(|| Fault::violated("a repeated snapshot request has the same payload"))?;
        self.ongoing.borrow_mut().insert(snapshot.clone(), latest);
        replaced
            .caller
            .reply(Err(Fault::genuine(ErrorCode::DUPLICATE_SNAPSHOT_REQUEST)));
        Ok(())
    }

    fn begin(&self, snapshot: &Snapshot, request: Ongoing<C>) {
        self.ongoing.borrow_mut().insert(snapshot.clone(), request);
        match self.host.setting() {
            Setting::Real => {}
            Setting::Simulated => {
                let time = self.host.now();
                self.previous
                    .take()
                    .filter(|previous| time - previous.time < self.gap)
                    .into_iter()
                    .for_each(|previous| self.host.report(rapid(&previous, snapshot, time)));
                self.previous.set(Some(Previous {
                    snapshot: snapshot.clone(),
                    time,
                }));
            }
        }
    }

    fn rest(&self) -> Operation<()> {
        self.host.pause(self.gap, Priority::DEFAULT_DELAY)
    }

    pub async fn take(&self, snapshot: Snapshot) -> Result<(), Fault> {
        let mut exposure = std::pin::pin!(self.exposed(&snapshot));
        let interruption = Interruption::causing(|| drop(self.rest()));
        match exposure.as_mut().await {
            Ok(()) => {
                self.rest().await?;
                interruption.avoided();
                self.finished.borrow_mut().remove(&snapshot);
                Ok(())
            }
            Err(fault) => {
                interruption.avoided();
                self.rest().await?;
                Err(fault)
            }
        }
    }

    async fn exposed(&self, snapshot: &Snapshot) -> Result<(), Fault> {
        let payload = self
            .ongoing
            .borrow()
            .get(snapshot)
            .map(|request| request.payload.clone())
            .ok_or_else(|| Fault::violated("a started snapshot is ongoing"))?;
        let folder = self.folders.of(snapshot);
        let interruption = Interruption::causing(|| self.host.report(failure(Fault::CANCELLED)));
        let mut copying = self.copier.copy(snapshot, &payload, folder);
        let copied = (&mut copying).await;
        interruption.avoided();
        let outcome = copied.and_then(|status| {
            let executed = Event::info(c"ExecTraceWorker")
                .detail(c"Uid", snapshot.id.to_string())
                .detail(c"Status", status)
                .detail(c"Role", snapshot.role.clone())
                .detail(c"Value", folder.to_owned())
                .detail(c"ExecPayload", payload.clone());
            self.host.report(about(executed));
            match status {
                0 => Ok(()),
                _ => Err(Fault::genuine(ErrorCode::OPERATION_FAILED)),
            }
        });
        match (outcome, snapshot.role.as_str()) {
            (Ok(()), STORAGE) => self.copier.print_storage_versions(),
            (Ok(()), _) => {}
            (Err(fault), _) => self.host.report(failure(fault)),
        }
        match outcome {
            Err(fault) if fault.code == ErrorCode::OPERATION_CANCELLED => Err(fault),
            _ => self.settle(snapshot, outcome),
        }
    }

    fn settle(&self, snapshot: &Snapshot, outcome: Result<(), Fault>) -> Result<(), Fault> {
        let request = self
            .ongoing
            .borrow_mut()
            .remove(snapshot)
            .ok_or_else(|| Fault::violated("a taken snapshot is still wanted"))?;
        self.finished.borrow_mut().insert(snapshot.clone(), outcome);
        request.caller.reply(outcome);
        Ok(())
    }
}

fn rapid(previous: &Previous, current: &Snapshot, time: f64) -> Event {
    let severity = match previous.snapshot == *current {
        true => Severity::Error,
        false => Severity::Info,
    };
    about(Event::new(severity, c"RapidSnapRequestsOnSameProcess"))
        .detail(c"CurrSnapUID", current.id.abbreviated())
        .detail(c"PrevSnapUID", previous.snapshot.id.abbreviated())
        .detail(c"CurrRole", current.role.clone())
        .detail(c"PrevRole", previous.snapshot.role.clone())
        .detail(c"GapTime", time - previous.time)
}
