use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    priority::Priority,
};
use futures::future::{Either, select};

const DAWDLE: Site = Site {
    component: "ClusterRecovery",
    number: 1405,
};

const DAWDLING: f64 = 10.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Amendment {
    Immaterial,
    Material,
}

pub trait Workshop {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn begin(&self) -> Result<(), Fault>;
    fn popped(&self) -> Operation<()>;
    fn read_system(&self) -> Operation<()>;
    fn adopt(&self) -> Result<(), Fault>;
    fn recruit(&self) -> Result<(), Fault>;
    fn recruits(&self) -> Operation<()>;
    fn emergency(&self, seconds: f64) -> Operation<()>;
    fn amend(&self) -> Result<Amendment, Fault>;
    fn conclude(&self) -> Result<(), Fault>;
}

#[derive(Clone, Copy, Debug)]
pub struct Forbearance {
    pub seconds: f64,
    pub growth: f64,
    pub ceiling: f64,
}

impl Forbearance {
    pub fn extended(self) -> Self {
        Self {
            seconds: self.ceiling.min(self.seconds * self.growth),
            ..self
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Work {
    Stalled,
    Complete,
}

pub struct Rebuild<W> {
    pub workshop: W,
    pub forbearance: Forbearance,
}

impl<W: Workshop> Rebuild<W> {
    pub async fn run(self) -> Result<(), Fault> {
        self.workshop.begin()?;
        self.dawdle().await?;
        self.workshop.popped().await?;
        self.workshop.read_system().await?;
        self.workshop.adopt()?;
        self.workshop.recruit()?;
        let mut forbearance = self.forbearance;
        let mut work = Work::Stalled;
        while work == Work::Stalled {
            work = self.attempt(forbearance.seconds).await?;
            forbearance = forbearance.extended();
        }
        Ok(())
    }

    async fn dawdle(&self) -> Result<(), Fault> {
        let host = self.workshop.host();
        match host.misbehaves(DAWDLE, Odds::Usual) {
            true => host.pause(DAWDLING, Priority::DEFAULT_DELAY).await,
            false => Ok(()),
        }
    }

    async fn attempt(&self, seconds: f64) -> Result<Work, Fault> {
        let emergency = self.workshop.emergency(seconds);
        match select(self.workshop.recruits(), emergency).await {
            Either::Left((recruited, _)) => {
                recruited?;
                self.workshop.conclude()?;
                Ok(Work::Complete)
            }
            Either::Right((declared, _)) => {
                declared?;
                if self.workshop.amend()? == Amendment::Material {
                    self.workshop.recruit()?;
                }
                Ok(Work::Stalled)
            }
        }
    }
}
