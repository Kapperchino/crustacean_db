use std::{cell::RefCell, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{
    degradation::{Limits, Relief, Remedy, Surroundings, Warden},
    incumbents::RemoteHealth,
    pacing::Interlude,
    scene::Patience,
};

pub struct Briefing {
    pub surroundings: Surroundings,
    pub limits: Limits,
}

pub trait Station {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn patience(&self) -> Patience;
    fn briefing(&self) -> Briefing;
    fn reconsider(&self);
    fn force_recovery(&self);
    fn fail_over(&self) -> Result<(), Fault>;
}

#[derive(Clone, Copy, Debug)]
pub struct Rounds {
    pub workers: f64,
    pub laps: u32,
    pub remote_delay: f64,
    pub remote: f64,
}

pub struct HealthMonitor<S> {
    pub station: S,
    pub warden: Rc<RefCell<Warden>>,
    pub rounds: Rounds,
}

impl<S: Station> HealthMonitor<S> {
    pub async fn watch_workers(self) -> Result<(), Fault> {
        loop {
            self.round().await.or_else(|fault| self.start_over(fault))?;
        }
    }

    async fn round(&self) -> Result<(), Fault> {
        self.settle().await?;
        self.inspect()?;
        self.rest(self.rounds.workers).await
    }

    fn start_over(&self, fault: Fault) -> Result<(), Fault> {
        match fault.code {
            ErrorCode::OPERATION_CANCELLED => Err(fault),
            _ => {
                let event = Event::new(Severity::Alarm, c"ClusterControllerHealthMonitorError");
                let event = event.by(Reporter::Nobody).because(fault);
                self.station.host().report(event);
                Ok(())
            }
        }
    }

    pub async fn watch_remote(self) -> Result<(), Fault> {
        self.rest(self.rounds.remote_delay).await?;
        self.warden.borrow_mut().start_remote_monitor();
        self.station.reconsider();
        let mut known = RemoteHealth::Healthy;
        loop {
            let surroundings = self.station.briefing().surroundings;
            let current = self.warden.borrow().remote_health(&surroundings);
            if (known, current) == (RemoteHealth::Unhealthy, RemoteHealth::Healthy) {
                self.station.reconsider();
            }
            known = current;
            self.rest(self.rounds.remote).await?;
        }
    }

    async fn settle(&self) -> Result<(), Fault> {
        while self.station.patience() == Patience::Waiting {
            self.interlude().pass(self.station.host()).await?;
        }
        Ok(())
    }

    fn interlude(&self) -> Interlude {
        Interlude {
            seconds: self.rounds.workers,
            laps: self.rounds.laps,
        }
    }

    fn rest(&self, seconds: f64) -> Operation<()> {
        self.station.host().pause(seconds, Priority::DEFAULT_DELAY)
    }

    fn inspect(&self) -> Result<(), Fault> {
        let Briefing {
            surroundings,
            limits,
        } = self.station.briefing();
        let host = self.station.host();
        let inspection = self
            .warden
            .borrow_mut()
            .inspect(&surroundings, &limits, host);
        self.apply(inspection.remedy)?;
        match inspection.relief {
            Relief::None => {}
            Relief::ServerRecovered => self.station.reconsider(),
        }
        Ok(())
    }

    fn apply(&self, remedy: Remedy) -> Result<(), Fault> {
        let report = |event| self.station.host().report(event);
        let alarm = |kind| Event::new(Severity::Alarm, kind);
        match remedy {
            Remedy::Nothing => {}
            Remedy::Recover { recent } => {
                report(
                    alarm(c"DegradedServerDetectedAndTriggerRecovery")
                        .detail(c"RecentRecoveryCountDueToHealth", recent),
                );
                self.station.force_recovery();
            }
            Remedy::Hesitate { recent } => report(
                alarm(c"RecentRecoveryCountHigh")
                    .once_per_second()
                    .detail(c"RecentRecoveryCountDueToHealth", recent),
            ),
            Remedy::SuggestRecovery => {
                report(alarm(c"DegradedServerDetectedAndSuggestRecovery"));
            }
            Remedy::FailOver => {
                report(alarm(c"DegradedServerDetectedAndTriggerFailover"));
                self.station.fail_over()?;
            }
            Remedy::SuggestFailover { up_time } => report(
                alarm(c"DegradedServerDetectedAndSuggestFailover").detail(c"CCUpTime", up_time),
            ),
        }
        Ok(())
    }
}
