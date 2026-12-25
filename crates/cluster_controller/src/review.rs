use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{refusal::Refusal, scene::Patience};

const MARGIN: f64 = 0.001;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Duty {
    Transactions,
    Storage,
    BlobWorkers,
    Singletons,
    Stall,
    Master,
    Remote,
}

impl Duty {
    pub const LOCAL: &'static [Self] = &[
        Self::Transactions,
        Self::Storage,
        Self::BlobWorkers,
        Self::Singletons,
        Self::Stall,
        Self::Master,
    ];
    pub const REMOTE: &'static [Self] = &[Self::Remote];
}

pub trait Agenda {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn last_recruitment(&self) -> f64;
    fn patience(&self) -> Patience;
    fn good_time(&self) -> Operation<()>;
    fn perform(&self, duty: Duty) -> Result<(), Fault>;
}

#[derive(Clone, Copy, Debug)]
pub struct Timing {
    pub interval: f64,
    pub quiet: f64,
}

pub struct Review<A> {
    pub agenda: A,
    pub timing: Timing,
    pub duties: &'static [Duty],
}

impl<A: Agenda> Review<A> {
    pub async fn hold(self) -> Result<(), Fault> {
        let outcome = self.meet().await;
        outcome.or_else(|fault| self.record(fault))
    }

    fn record(&self, fault: Fault) -> Result<(), Fault> {
        match fault == Refusal::NoMoreServers.into() {
            true => {}
            false => {
                let event = Event::error(c"CheckOutstandingError").because(fault);
                self.agenda.host().report(event);
            }
        }
        Ok(())
    }

    async fn meet(&self) -> Result<(), Fault> {
        self.pause(self.timing.interval).await?;
        while self.quiet_left().is_some() || self.agenda.patience() == Patience::Waiting {
            if let Some(left) = self.quiet_left() {
                self.pause(left).await?;
            }
            self.agenda.good_time().await?;
        }
        let mut duties = self.duties.iter();
        duties.try_for_each(|duty| self.agenda.perform(*duty))
    }

    fn quiet_left(&self) -> Option<f64> {
        let elapsed = self.agenda.host().now() - self.agenda.last_recruitment();
        (elapsed < self.timing.quiet).then_some(self.timing.quiet + MARGIN - elapsed)
    }

    fn pause(&self, seconds: f64) -> Operation<()> {
        self.agenda.host().pause(seconds, Priority::DEFAULT_DELAY)
    }
}
