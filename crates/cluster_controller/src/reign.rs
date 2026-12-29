use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::TryFutureExt;

use crate::{
    race::{first, lazily},
    refusal::Refusal,
};

const COORDINATORS_CHANGED: ErrorCode = ErrorCode(1027);

const SURVIVABLE: [ErrorCode; 15] = [
    ErrorCode(1000),
    ErrorCode(1005),
    ErrorCode(1008),
    ErrorCode(1011),
    ErrorCode(1028),
    ErrorCode(1100),
    ErrorCode(1200),
    ErrorCode(1202),
    ErrorCode(1203),
    ErrorCode(1204),
    ErrorCode(1205),
    ErrorCode(1209),
    ErrorCode(1210),
    ErrorCode(1212),
    ErrorCode(1214),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tenure {
    Continuing,
    Resigning,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Acquaintance {
    Unregistered,
    Registered,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Suspicion {
    pub reaction: f64,
    pub slope: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct Vigilance {
    pub reaction: f64,
    pub slope_during_recovery: f64,
    pub seconds_until_certain: f64,
}

impl Vigilance {
    pub fn suspicion(self, acquaintance: Acquaintance, reigned: f64) -> Suspicion {
        match acquaintance {
            Acquaintance::Registered => Suspicion {
                reaction: self.reaction,
                slope: -self.reaction / self.seconds_until_certain,
            },
            Acquaintance::Unregistered => Suspicion {
                reaction: reigned * self.slope_during_recovery,
                slope: self.slope_during_recovery,
            },
        }
    }
}

pub trait Palace {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn recruit(&self) -> Operation<()>;
    fn enthrone(&self) -> Result<(), Fault>;
    fn note_recovery(&self);
    fn recovery(&self) -> Operation<()>;
    fn acquaintance(&self) -> Acquaintance;
    fn downfall(&self, suspicion: Suspicion) -> Operation<()>;
    fn news(&self) -> Operation<()>;
    fn dispatch(&self) -> Operation<()>;
    fn acknowledge(&self) -> Result<(), Fault>;
    fn desertion(&self) -> Operation<()>;
    fn tenure(&self) -> Tenure;
    fn note_loss(&self);
    fn note_failure(&self, fault: Fault);
    fn abandon(&self);
    fn settle_actors(&self) -> Operation<()>;
    fn clear_actors(&self);
    fn rest(&self) -> Operation<()>;
    fn dismiss_requests(&self);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Watch {
    Uneventful,
    Overthrown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Omen {
    Word,
    Downfall,
    Dispatch,
    Desertion,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Underway,
    Concluded,
}

struct Regency<'a, P: Palace> {
    palace: &'a P,
    phase: Phase,
}

impl<P: Palace> Drop for Regency<'_, P> {
    fn drop(&mut self) {
        if self.phase == Phase::Underway {
            self.palace.note_failure(Fault::CANCELLED);
            self.palace.abandon();
            drop(self.palace.settle_actors());
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    Retry,
    Restart,
    Surrender,
}

pub struct Dynasty<P> {
    pub palace: P,
    pub vigilance: Vigilance,
    pub interlude: f64,
}

impl<P: Palace> Dynasty<P> {
    pub async fn endure(self) -> Result<(), Fault> {
        loop {
            if let Err(fault) = self.reign().await {
                self.mourn(fault).await?;
            }
        }
    }

    async fn reign(&self) -> Result<(), Fault> {
        let mut regency = Regency {
            palace: &self.palace,
            phase: Phase::Underway,
        };
        let outcome = self.rule().await;
        regency.phase = Phase::Concluded;
        outcome
    }

    async fn rule(&self) -> Result<(), Fault> {
        let crowned = self.palace.host().now();
        self.palace.recruit().await?;
        self.palace.enthrone()?;
        self.palace.note_recovery();
        let mut watch = Watch::Uneventful;
        while watch == Watch::Uneventful {
            watch = self.watch(crowned).await?;
        }
        match self.palace.tenure() {
            Tenure::Resigning => Err(Refusal::Restart.into()),
            Tenure::Continuing => self.succeed().await,
        }
    }

    async fn succeed(&self) -> Result<(), Fault> {
        self.palace.abandon();
        self.clean_up().await?;
        self.palace.rest().await?;
        self.palace.note_loss();
        Ok(())
    }

    async fn clean_up(&self) -> Result<(), Fault> {
        self.palace.settle_actors().await?;
        self.palace.clear_actors();
        Ok(())
    }

    fn report(&self, event: Event) {
        self.palace.host().report(event);
    }

    async fn watch(&self, crowned: f64) -> Result<Watch, Fault> {
        match self.omen(crowned).await? {
            Omen::Word => Ok(Watch::Uneventful),
            Omen::Downfall => Ok(Watch::Overthrown),
            Omen::Desertion => {
                Err(Refusal::contradiction("the master reports recovery until it ends").into())
            }
            Omen::Dispatch => {
                self.palace.acknowledge()?;
                Ok(Watch::Uneventful)
            }
        }
    }

    async fn omen(&self, crowned: f64) -> Result<Omen, Fault> {
        let palace = &self.palace;
        let recovery = lazily(|| palace.recovery()).map_ok(|()| Omen::Word);
        let downfall = lazily(|| palace.downfall(self.suspicion(crowned)));
        let news = lazily(|| palace.news()).map_ok(|()| Omen::Word);
        let dispatch = lazily(|| palace.dispatch()).map_ok(|()| Omen::Dispatch);
        let desertion = lazily(|| palace.desertion()).map_ok(|()| Omen::Desertion);
        let end = first(recovery, downfall.map_ok(|()| Omen::Downfall));
        first(end, first(news, first(dispatch, desertion))).await
    }

    fn suspicion(&self, crowned: f64) -> Suspicion {
        let reigned = self.palace.host().now() - crowned;
        self.vigilance
            .suspicion(self.palace.acquaintance(), reigned)
    }

    async fn mourn(&self, fault: Fault) -> Result<(), Fault> {
        self.palace.note_failure(fault);
        if fault.code != ErrorCode::OPERATION_CANCELLED {
            self.pause(0.0).await?;
        }
        self.palace.abandon();
        self.clean_up().await?;
        self.palace.dismiss_requests();
        match self.judge(fault) {
            Verdict::Restart => {
                self.report(Event::info(c"ClusterControllerTerminate").because(fault));
                Err(Refusal::Restart.into())
            }
            Verdict::Surrender => {
                self.report(Event::error(c"ClusterWatchDatabaseRetrying").because(fault));
                Err(fault)
            }
            Verdict::Retry => {
                let event = Event::new(Severity::Warning, c"ClusterRecoveryRetrying");
                self.report(event.because(fault));
                self.pause(self.interlude).await
            }
        }
    }

    fn judge(&self, fault: Fault) -> Verdict {
        match (self.palace.tenure(), fault.code) {
            (Tenure::Resigning, _) | (Tenure::Continuing, COORDINATORS_CHANGED) => Verdict::Restart,
            (Tenure::Continuing, code) if SURVIVABLE.contains(&code) => Verdict::Retry,
            (Tenure::Continuing, _) => Verdict::Surrender,
        }
    }

    fn pause(&self, seconds: f64) -> Operation<()> {
        self.palace.host().pause(seconds, Priority::DEFAULT_DELAY)
    }
}
