use std::convert::Infallible;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

const WITHHOLDING_INTERVAL: f64 = 10.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Removal {
    Awaited,
    Due(Fault),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Reach {
    Unrecovered,
    Recovered,
}

pub trait LogService: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn removal(&self) -> Removal;
    fn open(&self, reach: Reach);
    fn work(&self) -> Operation<()>;
    fn remove(&self) -> Result<(), Fault>;
}

pub async fn serve_generation(log: impl LogService, reach: Reach) -> Result<(), Fault> {
    let fault = match log.removal() {
        Removal::Due(fault) => {
            log.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
            fault
        }
        Removal::Awaited => {
            log.open(reach);
            log.work().await.err().unwrap_or(Fault::INTERNAL)
        }
    };
    match fault.code {
        ErrorCode::WORKER_REMOVED => log.remove(),
        _ => Err(fault),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Ending {
    Abandoned,
    Finished,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Publication {
    Allowed,
    Withheld,
}

pub trait RecoveryDesk: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn recovered(&self) -> Operation<()>;
    fn publication(&self) -> Publication;
    fn report_withheld(&self);
    fn report(&self, ending: Ending);
    fn completion_request(&self) -> Operation<()>;
    fn answer_completion(&self, ending: Ending);
}

pub async fn answer_recovered(desk: impl RecoveryDesk) -> Result<Infallible, Fault> {
    let ending = match desk.recovered().await {
        Ok(()) => Ok(Ending::Finished),
        Err(fault) if fault.code == ErrorCode::END_OF_STREAM => Ok(Ending::Abandoned),
        Err(fault) => Err(fault),
    }?;
    while desk.publication() == Publication::Withheld {
        desk.report_withheld();
        desk.host()
            .pause(WITHHOLDING_INTERVAL, Priority::DEFAULT_DELAY)
            .await?;
    }
    desk.report(ending);
    loop {
        desk.completion_request().await?;
        desk.answer_completion(ending);
    }
}

pub trait TrackingDesk: 'static {
    fn tracking_request(&self) -> Operation<()>;
    fn track(&self);
}

pub async fn answer_trackers(desk: impl TrackingDesk) -> Result<Infallible, Fault> {
    loop {
        desk.tracking_request().await?;
        desk.track();
    }
}
