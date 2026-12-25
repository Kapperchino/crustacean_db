use std::future::Future;

use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::{
    TryFutureExt,
    future::{Either, select, try_join},
};

use crate::{
    configuration::Extent,
    incumbents::{LogPlace, Stage},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogIndex {
    pub set: usize,
    pub log: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sighting {
    pub place: LogPlace,
    pub index: LogIndex,
}

#[derive(Clone, Debug)]
pub struct Landscape {
    pub stage: Stage,
    pub extent: Extent,
    pub logs: Vec<Sighting>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Representatives {
    pub primary: Option<LogIndex>,
    pub remote: Option<LogIndex>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Topology {
    Alone,
    Regional(Representatives),
}

impl Landscape {
    pub fn topology(&self) -> Topology {
        let alone = self.extent == Extent::OneRegion && self.stage >= Stage::AcceptingCommits;
        match alone {
            true => Topology::Alone,
            false => Topology::Regional(self.representatives()),
        }
    }

    fn representatives(&self) -> Representatives {
        match self.stage >= Stage::AllLogsRecruited {
            true => Representatives {
                primary: self.last(LogPlace::Primary),
                remote: self.last(LogPlace::Remote),
            },
            false => Representatives::default(),
        }
    }

    fn last(&self, place: LogPlace) -> Option<LogIndex> {
        let mut logs = self.logs.iter().rev();
        logs.find(|sighting| sighting.place == place)
            .map(|sighting| sighting.index)
    }
}

#[derive(Clone, Copy, Debug)]
struct Versions {
    primary: i64,
    remote: i64,
}

impl Versions {
    fn difference(self) -> Option<i64> {
        (self.primary.min(self.remote) > 0).then_some(self.primary - self.remote)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Primary,
    Remote,
}

pub trait Regions {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn landscape(&self) -> Landscape;
    fn change(&self) -> Operation<()>;
    fn engage(&self, representatives: Representatives);
    fn upheaval(&self) -> Operation<()>;
    fn measure(&self, side: Side) -> Operation<i64>;
    fn forget(&self);
    fn publish(&self, difference: i64);
    fn reconsider(&self);
}

#[derive(Clone, Copy, Debug)]
pub struct Yardstick {
    pub interval: f64,
    pub tolerated: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Measuring,
    Resting,
    Outdated,
}

#[derive(Clone, Copy, Debug)]
pub struct Journal {
    silence: f64,
    written: f64,
}

impl Journal {
    pub fn silent_for(silence: f64) -> Self {
        Self {
            silence,
            written: 0.0,
        }
    }

    fn write(&mut self, host: &impl Host, difference: i64) {
        let now = host.now();
        if now - self.written > self.silence {
            self.written = now;
            host.report(
                Event::info(c"DatacenterVersionDifference").detail(c"Difference", difference),
            );
        }
    }
}

pub struct LagTracker<R> {
    pub regions: R,
    pub yardstick: Yardstick,
    pub journal: Journal,
}

impl<R: Regions> LagTracker<R> {
    pub async fn track(mut self) -> Result<(), Fault> {
        loop {
            self.regions.forget();
            match self.regions.landscape().topology() {
                Topology::Alone => {
                    self.regions.publish(0);
                    self.regions.reconsider();
                    self.regions.change().await?;
                }
                Topology::Regional(representatives) => {
                    self.regions.engage(representatives);
                    match representatives {
                        Representatives {
                            primary: Some(_),
                            remote: Some(_),
                        } => self.compare().await?,
                        _ => self.regions.change().await?,
                    }
                }
            }
        }
    }

    async fn compare(&mut self) -> Result<(), Fault> {
        let mut known = None;
        let mut phase = Phase::Measuring;
        while phase != Phase::Outdated {
            phase = self.step(phase, &mut known).await?;
        }
        Ok(())
    }

    async fn step(&mut self, phase: Phase, known: &mut Option<i64>) -> Result<Phase, Fault> {
        match phase {
            Phase::Measuring => {
                let versions = self.unless_changed(self.versions()).await?;
                let difference = versions.and_then(Versions::difference);
                difference
                    .into_iter()
                    .for_each(|difference| self.digest(difference, known.replace(difference)));
                Ok(versions.map_or(Phase::Outdated, |_| Phase::Resting))
            }
            Phase::Resting => {
                let host = self.regions.host();
                let rest = host.pause(self.yardstick.interval, Priority::DEFAULT_DELAY);
                let rested = self.unless_changed(rest).await?;
                Ok(rested.map_or(Phase::Outdated, |()| Phase::Measuring))
            }
            Phase::Outdated => Ok(Phase::Outdated),
        }
    }

    fn versions(&self) -> impl Future<Output = Result<Versions, Fault>> + Unpin + use<R> {
        let primary = self.regions.measure(Side::Primary);
        let remote = self.regions.measure(Side::Remote);
        try_join(primary, remote).map_ok(|(primary, remote)| Versions { primary, remote })
    }

    async fn unless_changed<T>(
        &self,
        work: impl Future<Output = Result<T, Fault>> + Unpin,
    ) -> Result<Option<T>, Fault> {
        match select(work, self.regions.upheaval()).await {
            Either::Left((done, _)) => done.map(Some),
            Either::Right((changed, _)) => changed.map(|()| None),
        }
    }

    fn digest(&mut self, difference: i64, known: Option<i64>) {
        let tolerated = self.yardstick.tolerated;
        let troubled = known.is_none_or(|known| known >= tolerated);
        self.regions.publish(difference);
        if troubled && difference < tolerated {
            self.regions.reconsider();
        }
        self.journal.write(self.regions.host(), difference);
    }
}
