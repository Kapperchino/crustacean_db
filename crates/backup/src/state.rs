use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use crustacean_core::version::Version;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::Host,
    notified::Notified,
    trigger::{Trigger, Watched},
};

use crate::{
    assignment::{Assignment, Era},
    enrollment::Enrolling,
    job::{Job, Readiness},
    keys::{self, Jobs},
    messages::Backlog,
    progress::Epoch,
    services::{Cluster, Gauged, Gauges, Logs},
    uid::Uid,
};

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Knobs {
    pub lock_bytes: i64,
    pub row_limit: i32,
    pub block_bytes: i32,
    pub upload_seconds: f64,
    pub idle_pop_seconds: f64,
    pub logging_seconds: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pulling {
    Active,
    Idle,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Duty {
    Serving,
    Displaced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Demand {
    Needed,
    Unneeded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pausing {
    Running,
    Paused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Versions {
    pub saved: Version,
    pub popped: Version,
    pub known_committed: Version,
}

pub struct State<C: Cluster> {
    pub cluster: C,
    pub assignment: Assignment,
    pub knobs: Knobs,
    pub versions: Cell<Versions>,
    pub oldest_epoch: Cell<Epoch>,
    pub pulling: Cell<Pulling>,
    pub demand: Cell<Demand>,
    pub duty: Cell<Duty>,
    pub pulled: Notified<Version>,
    pub pausing: Watched<Pausing>,
    pub logs: Watched<Option<C::Logs>>,
    pub backlog: Backlog<C::Host>,
    pub jobs: RefCell<BTreeMap<Uid, Rc<Job<C>>>>,
    pub jobs_changed: Trigger,
    pub finished: Trigger,
}

impl<C: Cluster> Gauged for State<C> {
    fn gauges(&self) -> Gauges {
        let versions = self.versions.get();
        Gauges {
            saved: versions.saved,
            known_committed: versions.known_committed,
            queued: self.backlog.len(),
            buffered_bytes: self.backlog.buffered_bytes(),
            available_bytes: self.backlog.available_bytes(),
        }
    }
}

impl<C: Cluster> State<C> {
    pub fn new(cluster: C, assignment: Assignment, knobs: Knobs) -> Self {
        let unstarted = Version(assignment.start.0 - 1);
        let backlog = Backlog::new(cluster.host().clone(), knobs.lock_bytes);
        Self {
            cluster,
            assignment,
            knobs,
            versions: Cell::new(Versions {
                saved: unstarted,
                popped: unstarted,
                known_committed: keys::INVALID,
            }),
            oldest_epoch: Cell::new(Epoch(0)),
            pulling: Cell::new(Pulling::Idle),
            demand: Cell::new(Demand::Needed),
            duty: Cell::new(Duty::Serving),
            pulled: Notified::new(Version(0)),
            pausing: Watched::new(Pausing::Running),
            logs: Watched::new(None),
            backlog,
            jobs: RefCell::default(),
            jobs_changed: Trigger::default(),
            finished: Trigger::default(),
        }
    }

    pub fn report(&self, event: Event) {
        self.cluster.host().report(event);
    }

    pub fn is_fully_pulled(&self) -> bool {
        self.assignment
            .era
            .last()
            .is_some_and(|last| self.pulled.get() > last)
    }

    pub fn is_finished(&self) -> bool {
        let is_saved = self
            .assignment
            .era
            .last()
            .is_some_and(|last| self.versions.get().saved >= last);
        is_saved || self.duty.get() == Duty::Displaced || self.demand.get() == Demand::Unneeded
    }

    pub fn upload_limit(&self) -> Version {
        match self.assignment.era {
            Era::Current => self.versions.get().known_committed,
            Era::Past { last } => last,
        }
    }

    pub fn learn_committed(&self, version: Version) {
        self.versions.update(|versions| Versions {
            known_committed: versions.known_committed.max(version),
            ..versions
        });
    }

    pub fn skip_through(&self, committed: Version) {
        self.versions.update(|versions| Versions {
            popped: versions.popped.max(committed).max(versions.saved),
            ..versions
        });
    }

    pub fn mark_saved(&self, version: Version) {
        self.versions.update(|versions| Versions {
            saved: versions.saved.max(version),
            ..versions
        });
    }

    pub fn pop(&self) {
        let versions = self.versions.get();
        let is_oldest = self.assignment.epoch <= self.oldest_epoch.get();
        match (is_oldest, self.duty.get(), self.logs.get()) {
            (true, Duty::Serving, Some(logs)) => {
                logs.pop(versions.popped.max(versions.saved), self.assignment.tag);
            }
            _ => self.report(
                Event::info(c"BackupWorkerPopDeferred")
                    .once_per_second()
                    .detail(c"BackupEpoch", self.assignment.epoch.0 as i64)
                    .detail(c"OldestEpoch", self.oldest_epoch.get().0 as i64)
                    .detail(c"Version", versions.saved.0),
            ),
        }
    }

    pub fn displace(&self) {
        self.duty.set(Duty::Displaced);
        self.running_jobs().iter().for_each(|job| job.leave());
        self.finished.fire();
    }

    fn running_jobs(&self) -> Vec<Rc<Job<C>>> {
        self.jobs.borrow().values().cloned().collect()
    }

    pub fn demand_for(&self, active: &Jobs) -> Demand {
        let is_needed = self
            .assignment
            .era
            .last()
            .is_none_or(|last| active.0.iter().any(|job| job.version < last));
        match is_needed {
            true => Demand::Needed,
            false => Demand::Unneeded,
        }
    }

    pub fn change_jobs(&self, active: &Jobs) {
        let stopped: Vec<_> = self
            .jobs
            .borrow()
            .iter()
            .filter(|(id, _)| active.0.iter().all(|job| job.id != **id))
            .map(|(_, job)| job.clone())
            .collect();
        let added: Vec<_> = active
            .0
            .iter()
            .filter(|job| !self.jobs.borrow().contains_key(&job.id))
            .copied()
            .collect();
        added.iter().for_each(|job| {
            let enrollment = self
                .assignment
                .is_for_recruited_epoch()
                .then(|| self.enrolling(job.id).run());
            let opened = Job::open(&self.cluster, job.id, job.version, enrollment);
            self.jobs.borrow_mut().insert(job.id, Rc::new(opened));
            self.report(
                Event::info(c"BackupWorkerAddJob")
                    .detail(c"BackupID", job.id)
                    .detail(c"Version", job.version.0),
            );
        });
        stopped.iter().for_each(|job| job.stop());
        if let Some(earliest) = added.iter().map(|job| job.version).min() {
            self.start_no_earlier_than(earliest);
        }
        if added.len() + stopped.len() > 0 {
            self.jobs_changed.fire();
        }
    }

    fn enrolling(&self, job: Uid) -> Enrolling<C> {
        Enrolling {
            cluster: self.cluster.clone(),
            assignment: self.assignment.clone(),
            job,
        }
    }

    fn start_no_earlier_than(&self, earliest: Version) {
        let is_untouched = self.versions.get().saved.0 + 1 == self.assignment.start.0;
        if self.assignment.epoch < self.assignment.recruited && is_untouched {
            self.mark_saved(earliest);
        }
    }

    pub async fn load_jobs(&self) -> Result<(), Fault> {
        while self.is_loading() {
            self.forget_stopped_jobs();
            let running = self.running_jobs();
            futures::future::try_join_all(running.iter().map(|job| job.loaded())).await?;
        }
        Ok(())
    }

    fn is_loading(&self) -> bool {
        self.jobs
            .borrow()
            .values()
            .any(|job| matches!(job.readiness(), Readiness::Loading))
    }

    fn forget_stopped_jobs(&self) {
        let stopped: Vec<_> = self
            .jobs
            .borrow_mut()
            .extract_if(.., |_, job| matches!(job.readiness(), Readiness::Stopped))
            .collect();
        stopped.into_iter().for_each(|(id, _)| {
            self.report(Event::info(c"BackupWorkerRemoveStoppedContainer").detail(c"BackupId", id));
        });
    }
}
