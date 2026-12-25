use std::rc::Rc;

use crustacean_runtime::{event::Event, fault::Fault, host::Host, promise::Promised};
use futures::future::{Either, select};

use crate::{
    actor::Actor,
    assignment::Assignment,
    crew::Crew,
    services::{Cluster, Gauged, Logs},
    shift::Shift,
    state::{Demand, Knobs, State},
    upload::Uploader,
    watch::{
        Presence, Until, WORKER_REMOVED, observe, publish_progress, watch_for_displacement,
        watch_for_pauses,
    },
};

enum Ending {
    Interrupted,
    Draining(Fault),
    Written,
}

struct Obituary<H: Host> {
    host: H,
    ending: Ending,
}

impl<H: Host> Obituary<H> {
    fn shutdown_failed(&self, fault: Fault) {
        self.host
            .report(Event::info(c"BackupWorkerShutdownError").because(fault));
    }

    fn write(&mut self, fault: Fault) {
        self.ending = Ending::Written;
        self.host
            .report(Event::info(c"BackupWorkerTerminated").because(fault));
    }
}

impl<H: Host> Drop for Obituary<H> {
    fn drop(&mut self) {
        match std::mem::replace(&mut self.ending, Ending::Written) {
            Ending::Written => {}
            Ending::Interrupted => self.write(Fault::CANCELLED),
            Ending::Draining(fault) => {
                self.shutdown_failed(Fault::CANCELLED);
                self.write(fault);
            }
        }
    }
}

enum Notice {
    LogsChanged,
    Uploaded,
}

pub struct Worker<C: Cluster> {
    upload: Actor<()>,
    pull: Option<Actor<()>>,
    crew: Crew,
    state: Rc<State<C>>,
}

impl<C: Cluster> Worker<C> {
    pub async fn serve(cluster: C, assignment: Assignment, knobs: Knobs) -> Result<(), Fault> {
        let host = cluster.host().clone();
        let state = Rc::new(State::new(cluster, assignment, knobs));
        let gauged: Rc<dyn Gauged> = state.clone();
        state.cluster.expose(Rc::downgrade(&gauged));
        let mut worker = Self {
            state,
            crew: Crew::default(),
            pull: None,
            upload: Actor::launch(Promised::never()),
        };
        let mut obituary = Obituary {
            host,
            ending: Ending::Interrupted,
        };
        match worker.work().await {
            Ok(()) => {
                obituary.ending = Ending::Written;
                Ok(())
            }
            Err(WORKER_REMOVED) => {
                obituary.ending = Ending::Draining(WORKER_REMOVED);
                if let Err(fault) = worker.drain().await {
                    obituary.shutdown_failed(fault);
                }
                obituary.write(WORKER_REMOVED);
                Ok(())
            }
            Err(fault) => {
                obituary.write(fault);
                Err(fault)
            }
        }
    }

    async fn work(&mut self) -> Result<(), Fault> {
        self.enlist_crew();
        let presence = observe(&self.state, Until::Known).await?;
        let demand = self.state.demand.get();
        self.state.report(
            Event::info(c"BackupWorkerWaitKey")
                .detail(c"Present", i64::from(presence == Presence::Present))
                .detail(c"ExitEarly", i64::from(demand == Demand::Unneeded)),
        );
        match demand {
            Demand::Unneeded => self.upload = Actor::launch(async { Ok(()) }),
            Demand::Needed => {
                self.pull = Some(Actor::launch(Shift::new(self.state.clone()).run(presence)));
                self.upload = Actor::launch(Uploader::new(self.state.clone()).run());
            }
        }
        self.wait_for_uploads().await?;
        let epoch = self.state.assignment.epoch;
        self.state
            .report(Event::info(c"BackupWorkerDone").detail(c"BackupEpoch", epoch.0 as i64));
        self.state.cluster.announce_finished(epoch).await
    }

    fn enlist_crew(&self) {
        let state = &self.state;
        let assignment = &state.assignment;
        state.report(
            Event::info(c"BackupWorkerStart")
                .detail(c"Tag", assignment.tag.to_string())
                .detail(c"TotalTags", i64::from(assignment.total_tags))
                .detail(c"StartVersion", assignment.start.0)
                .detail(
                    c"EndVersion",
                    assignment.era.last().map_or(-1, |last| last.0),
                )
                .detail(c"LogEpoch", assignment.recruited.0 as i64)
                .detail(c"BackupEpoch", assignment.epoch.0 as i64),
        );
        self.crew.enlist(watch_for_displacement(state.clone()));
        self.crew.enlist(state.cluster.answer_health_checks());
        if assignment.leads() {
            self.crew.enlist(publish_progress(state.clone()));
        }
        self.crew.enlist(watch_for_pauses(state.clone()));
    }

    async fn wait_for_uploads(&mut self) -> Result<(), Fault> {
        let mut failure = self.crew.failure();
        let mut notice = Notice::LogsChanged;
        while let Notice::LogsChanged = notice {
            let logs_changed = self.state.cluster.changed();
            self.refresh_logs();
            let ending = select(&mut self.upload, &mut failure);
            notice = match select(ending, logs_changed).await {
                Either::Left((Either::Left((uploaded, _)), _)) => {
                    uploaded.map(|()| Notice::Uploaded)?
                }
                Either::Left((Either::Right((failed, _)), _)) => {
                    failed.map(|()| Notice::Uploaded)?
                }
                Either::Right((changed, _)) => changed.map(|()| Notice::LogsChanged)?,
            };
        }
        Ok(())
    }

    fn refresh_logs(&self) {
        let state = &self.state;
        let logs = state.cluster.logs();
        let has_backup_locality = logs.is_some();
        if let Some(logs) = logs {
            let oldest = logs.oldest_epoch();
            state.logs.set(Some(logs));
            state.oldest_epoch.set(state.oldest_epoch.get().max(oldest));
        }
        state.report(
            Event::info(c"BackupWorkerLogSystem")
                .detail(c"HasBackupLocality", i64::from(has_backup_locality))
                .detail(c"OldestBackupEpoch", state.oldest_epoch.get().0 as i64)
                .detail(c"Tag", state.assignment.tag.to_string()),
        );
    }

    async fn drain(&mut self) -> Result<(), Fault> {
        self.pull = None;
        self.state.displace();
        (&mut self.upload).await
    }
}
