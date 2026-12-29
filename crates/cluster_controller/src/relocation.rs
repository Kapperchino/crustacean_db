use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{disturbance::Recovery, refusal::Refusal, reign::Tenure};

const COORDINATORS_CHANGED: Fault = Fault::genuine(ErrorCode(1027));

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Petitioner {
    Subject,
    Stranger,
}

pub trait Chancery {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn petition(&self) -> Operation<()>;
    fn admit(&self) -> Petitioner;
    fn tenure(&self) -> Tenure;
    fn resign(&self);
    fn unfinished_write(&self) -> Option<Operation<()>>;
    fn recovery(&self) -> Recovery;
    fn write_final_generation(&self) -> Operation<()>;
    fn relocate(&self) -> Operation<()>;
    fn refuse(&self, fault: Fault);
}

pub async fn relocate_coordinators(chancery: impl Chancery) -> Result<(), Fault> {
    chancery.petition().await?;
    match (chancery.admit(), chancery.tenure()) {
        (Petitioner::Stranger, _) => Err(COORDINATORS_CHANGED),
        (Petitioner::Subject, Tenure::Resigning) => Err(Refusal::Restart.into()),
        (Petitioner::Subject, Tenure::Continuing) => {
            chancery.resign();
            relocate(&chancery).await
        }
    }
}

async fn relocate(chancery: &impl Chancery) -> Result<(), Fault> {
    while let Some(write) = chancery.unfinished_write() {
        write.await?;
        let host = chancery.host();
        host.pause(0.0, Priority::DEFAULT_DELAY).await?;
    }
    match chancery.recovery() {
        Recovery::Underway => chancery.write_final_generation().await?,
        Recovery::Complete => {}
    }
    let relocated = chancery.relocate().await;
    let refusal = relocated
        .err()
        .filter(|fault| fault.code != ErrorCode::OPERATION_CANCELLED);
    refusal.into_iter().for_each(|fault| chancery.refuse(fault));
    relocated?;
    Err(Refusal::contradiction("a move of the coordinators ends with an error").into())
}
