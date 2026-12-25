use std::{
    cell::{Cell, RefCell},
    future::Future,
};

use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;

use crate::{actor::Actor, config::Ranges, services::Cluster, uid::Uid};

enum Stage {
    Running { enrolling: Option<Actor<()>> },
    Stopped,
}

pub struct Destination<C: Cluster> {
    pub container: C::Container,
    pub ranges: Option<Ranges>,
}

pub struct Job<C: Cluster> {
    pub start: Version,
    pub saved_until: Cell<Option<Version>>,
    container: Actor<Option<C::Container>>,
    ranges: Actor<Option<Ranges>>,
    stage: RefCell<Stage>,
}

pub enum Readiness {
    Stopped,
    Loading,
    Loaded,
}

impl<C: Cluster> Job<C> {
    pub fn open(
        cluster: &C,
        id: Uid,
        start: Version,
        enrollment: Option<impl Future<Output = Result<(), Fault>> + 'static>,
    ) -> Self {
        Self {
            start,
            saved_until: Cell::new(None),
            container: Actor::launch(cluster.container(id)),
            ranges: Actor::launch(Ranges::load(cluster.database().clone(), id)),
            stage: RefCell::new(Stage::Running {
                enrolling: enrollment.map(Actor::launch),
            }),
        }
    }

    pub fn stop(&self) {
        let stopped = self.stage.replace(Stage::Stopped);
        drop(stopped);
    }

    pub fn leave(&self) {
        let enrolling = match &mut *self.stage.borrow_mut() {
            Stage::Running { enrolling } => enrolling.take(),
            Stage::Stopped => None,
        };
        drop(enrolling);
    }

    pub fn readiness(&self) -> Readiness {
        match (
            &*self.stage.borrow(),
            self.container.outcome(),
            self.ranges.outcome(),
        ) {
            (Stage::Stopped, ..) => Readiness::Stopped,
            (_, Some(_), Some(_)) => Readiness::Loaded,
            _ => Readiness::Loading,
        }
    }

    pub async fn loaded(&self) -> Result<(), Fault> {
        futures::try_join!(self.container.promised(), self.ranges.promised()).map(|_| ())
    }

    pub fn destination(&self) -> Result<Option<Destination<C>>, Fault> {
        let container = match &*self.stage.borrow() {
            Stage::Stopped => None,
            Stage::Running { .. } => self
                .container
                .outcome()
                .ok_or_else(|| Fault::violated("a running backup has opened its container"))??,
        };
        container
            .map(|container| {
                let ranges = self
                    .ranges
                    .outcome()
                    .ok_or_else(|| Fault::violated("a running backup has loaded its ranges"))??;
                Ok(Destination { container, ranges })
            })
            .transpose()
    }
}
