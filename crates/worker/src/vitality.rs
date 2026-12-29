use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

pub trait Ward {
    fn arrival(&self) -> Operation<()>;
    fn admit(&self) -> usize;
    fn release_oldest(&self);
}

pub async fn keep_waiting(ward: impl Ward, capacity: usize) -> Result<(), Fault> {
    loop {
        ward.arrival().await?;
        if ward.admit() > capacity {
            ward.release_oldest();
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pulse {
    Beating,
    Lost,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Condition {
    Reachable,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rounds {
    pub interval: f64,
    pub priority: Priority,
}

pub trait Patient {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn pulse(&self) -> Operation<Pulse>;
    fn mourn(&self);
}

pub trait Monitored: Patient {
    fn condition(&self) -> Condition;
    fn condition_change(&self) -> Operation<()>;
    fn publish(&self, condition: Condition);
}

pub trait Condemned: Patient {
    fn condition(&self) -> Condition;
    fn respite(&self) -> Operation<()>;
}

impl Rounds {
    pub async fn until_condemned(self, patient: &impl Condemned) -> Result<(), Fault> {
        let mut condition = Condition::Reachable;
        while condition == Condition::Reachable {
            self.until_failure(patient).await?;
            patient.respite().await?;
            condition = patient.condition();
        }
        Ok(())
    }

    pub async fn until_failure(self, patient: &impl Patient) -> Result<(), Fault> {
        let mut pulse = Pulse::Beating;
        while pulse == Pulse::Beating {
            pulse = examined(patient, self.visit(patient).await)?;
        }
        patient.mourn();
        Ok(())
    }

    pub async fn track(self, patient: &impl Monitored) -> Result<(), Fault> {
        loop {
            examined(patient, self.check(patient).await)?;
        }
    }

    async fn check(self, patient: &impl Monitored) -> Result<(), Fault> {
        let condition = patient.condition();
        patient.publish(condition);
        match condition {
            Condition::Failed => patient.condition_change().await,
            Condition::Reachable => self.visit(patient).await.map(drop),
        }
    }

    async fn visit(self, patient: &impl Patient) -> Result<Pulse, Fault> {
        let began = patient.host().now();
        let pulse = patient.pulse().await?;
        match pulse {
            Pulse::Lost => {}
            Pulse::Beating => self.rest(patient.host(), began).await?,
        }
        Ok(pulse)
    }

    async fn rest(self, host: &impl Host, began: f64) -> Result<(), Fault> {
        let remaining = began + self.interval - host.now();
        match remaining > 0.0 {
            true => host.pause(remaining, self.priority).await,
            false => Ok(()),
        }
    }
}

fn examined<T>(patient: &impl Patient, examination: Result<T, Fault>) -> Result<T, Fault> {
    examination.map_err(|fault| match fault.code {
        ErrorCode::OPERATION_CANCELLED => fault,
        _ => {
            let event = Event::error(c"WaitFailureClientError").unnamed();
            patient.host().report(event.because(fault));
            Fault::violated("a watch for failures does not fail itself")
        }
    })
}
