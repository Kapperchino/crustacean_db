use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::future::{Either, pending, select};

use crate::records::Records;

const CENSUS_INTERVAL: f64 = 60.0;
const ANOTHER_KIND_OF_CLUSTER: ErrorCode = ErrorCode(2161);

pub trait EncryptionDesk {
    fn enquiry(&self) -> Operation<()>;
    fn acknowledge(&self);
    fn mode(&self) -> Operation<()>;
    fn answer(&self);
}

pub async fn answer_enquiries(desk: impl EncryptionDesk) -> Result<(), Fault> {
    loop {
        desk.enquiry().await?;
        desk.acknowledge();
        desk.mode().await?;
        desk.answer();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Federation {
    Managing,
    Other,
}

pub trait CensusDesk: Records {
    fn federation(&self) -> Federation;
    fn change(&self) -> Operation<()>;
    fn count(&self) -> Operation<()>;
}

pub async fn keep_census(desk: impl CensusDesk) -> Result<(), Fault> {
    loop {
        let due = match desk.federation() {
            Federation::Managing => desk.host().pause(CENSUS_INTERVAL, Priority::DEFAULT_DELAY),
            Federation::Other => Box::pin(pending()),
        };
        match select(desk.change(), due).await {
            Either::Left((changed, _)) => changed?,
            Either::Right((due, _)) => {
                due?;
                desk.count().await.or_else(tolerate)?;
            }
        }
    }
}

fn tolerate(fault: Fault) -> Result<(), Fault> {
    match fault.code {
        ANOTHER_KIND_OF_CLUSTER => Ok(()),
        _ => Err(fault),
    }
}
