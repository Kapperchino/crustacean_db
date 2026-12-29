use std::rc::Rc;

use crustacean_core::version::Version;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promised,
};
use futures::{
    FutureExt,
    future::{Either, select},
};

use crate::{
    actor::Actor,
    pull::Puller,
    services::Cluster,
    state::{Pulling, State},
    watch::{Presence, Until, observe},
};

const IDLE_PRIORITY: Priority = Priority::DEFAULT_ENDPOINT;

enum Stage {
    Shift(Presence),
    Finished,
}

pub struct Shift<C: Cluster> {
    state: Rc<State<C>>,
    committed: Operation<Version>,
}

impl<C: Cluster> Shift<C> {
    pub fn new(state: Rc<State<C>>) -> Self {
        Self {
            state,
            committed: Promised::never().boxed_local(),
        }
    }

    pub async fn run(mut self, presence: Presence) -> Result<(), Fault> {
        let mut stage = Stage::Shift(presence);
        while let Stage::Shift(presence) = stage {
            let changed = observe(&self.state, Until::Becomes(presence.opposite()));
            stage = match presence {
                Presence::Present => self.work(changed).await?,
                Presence::Absent => self.idle(changed).await?,
            };
        }
        Ok(())
    }

    async fn work(&self, changed: Actor<Presence>) -> Result<Stage, Fault> {
        let state = &self.state;
        state.pulling.set(Pulling::Active);
        let mut pulling = Actor::launch(Puller::new(state.clone()).run());
        let mut changed = changed;
        match select(&mut changed, &mut pulling).await {
            Either::Left((presence, _)) => presence.map(|_| ())?,
            Either::Right((finished, _)) => finished?,
        }
        match pulling.outcome() {
            Some(finished) => {
                state.pulling.set(Pulling::Idle);
                finished.map(|()| Stage::Finished)
            }
            None => {
                let current = state.cluster.known_committed().await?;
                state.pulled.at_least(current).await?;
                state.pulling.set(Pulling::Idle);
                drop(pulling);
                state.report(
                    Event::info(c"BackupWorkerPaused").detail(c"Reson", "NoBackup".to_owned()),
                );
                changed.await.map(Stage::Shift)
            }
        }
    }

    async fn idle(&mut self, mut changed: Actor<Presence>) -> Result<Stage, Fault> {
        self.committed = self.state.cluster.known_committed();
        let mut presence = None;
        while presence.is_none() {
            let next_pop = self
                .state
                .cluster
                .host()
                .pause(self.state.knobs.idle_pop_seconds, IDLE_PRIORITY);
            let turn = select(&mut self.committed, next_pop);
            match select(&mut changed, turn).await {
                Either::Left((changed, _)) => presence = Some(changed?),
                Either::Right((Either::Left((version, _)), _)) => {
                    self.committed = self.skip(version?);
                }
                Either::Right((Either::Right((rested, _)), _)) => {
                    rested?;
                    self.committed = self.state.cluster.known_committed();
                }
            }
        }
        presence
            .map(Stage::Shift)
            .ok_or_else(|| Fault::violated("a shift starts with a presence"))
    }

    fn skip(&self, committed: Version) -> Operation<Version> {
        let state = &self.state;
        state.skip_through(committed);
        state.learn_committed(committed);
        let versions = state.versions.get();
        state.report(
            Event::info(c"BackupWorkerNoopPop")
                .detail(c"SavedVersion", versions.saved.0)
                .detail(c"PopVersion", versions.popped.0),
        );
        state.pop();
        Promised::never().boxed_local()
    }
}
