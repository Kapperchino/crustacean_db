use std::rc::Rc;

use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    fault::Fault,
    host::Host,
};

use crate::{
    cluster::{Cluster, Retrying, Transaction, Unused},
    halt::Halt,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Activity {
    Quiet,
    Busy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Strictness {
    Warnings,
    Errors,
}

pub struct Inspection<H, C> {
    pub host: H,
    pub cluster: C,
    pub activity: Activity,
    pub strictness: Strictness,
    pub flaw: Rc<dyn Fn()>,
}

impl<H: Host, C: Cluster> Inspection<H, C> {
    pub fn fail(&self, reason: &str) {
        let severity = match self.strictness {
            Strictness::Warnings => Severity::Warning,
            Strictness::Errors => Severity::Error,
        };
        self.fail_with(severity, reason);
    }

    pub fn fail_with(&self, severity: Severity, reason: &str) {
        (self.flaw)();
        let workload = match self.activity {
            Activity::Quiet => "QuiescentCheck",
            Activity::Busy => "ConsistencyCheck",
        };
        let event = Event::new(severity, c"TestFailure")
            .detail(c"Workload", workload)
            .detail(c"Reason", format!("Consistency check: {reason}"));
        self.report(event);
    }

    pub fn report(&self, event: Event) {
        self.host.report(event.by(Reporter::Nobody));
    }

    pub async fn version(&self) -> Result<Version, Fault> {
        self.cluster.skip_draws_of(Unused::Transaction);
        let mut transaction = self.cluster.transaction();
        let mut version = transaction.read_version().await;
        while let Err(fault) = version {
            transaction.recover(fault).await?;
            transaction = self.cluster.transaction();
            version = transaction.read_version().await;
        }
        version
    }
}

pub async fn persistently<T>(
    retries: &impl Retrying,
    attempt: impl AsyncFn() -> Result<T, Fault>,
) -> Result<T, Fault> {
    let mut outcome = attempt().await;
    while let Err(fault) = outcome {
        retries.recover(fault).await?;
        outcome = attempt().await;
    }
    outcome
}

pub async fn insistently<T>(
    retries: &impl Retrying,
    warn: impl Fn(Fault),
    mut attempt: impl AsyncFnMut() -> Result<T, Halt>,
) -> Result<T, Halt> {
    let mut outcome = attempt().await;
    while let Err(Halt::Failed(fault)) = outcome {
        retries.recover(fault).await?;
        warn(fault);
        outcome = attempt().await;
    }
    outcome
}
