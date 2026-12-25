use crustacean_runtime::{fault::Fault, host::Operation};

pub trait AuditDesk {
    fn request(&self) -> Operation<()>;
    fn acknowledge(&self);
    fn accept(&self) -> Result<(), Fault>;
}

pub async fn receive_audits(desk: impl AuditDesk) -> Result<(), Fault> {
    loop {
        desk.request().await?;
        desk.acknowledge();
        desk.accept()?;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Distributor {
    Awaited,
    Serving,
}

pub trait Audit {
    fn distributor(&self) -> Distributor;
    fn change(&self) -> Operation<()>;
    fn begin(&self);
    fn perform(&self) -> Operation<()>;
    fn conclude(&self) -> Result<(), Fault>;
    fn fail(&self, fault: Fault);
}

pub async fn conduct(audit: impl Audit) -> Result<(), Fault> {
    let conducted = attempt(&audit).await;
    conducted.unwrap_or_else(|fault| audit.fail(fault));
    Ok(())
}

async fn attempt(audit: &impl Audit) -> Result<(), Fault> {
    while audit.distributor() == Distributor::Awaited {
        audit.change().await?;
    }
    audit.begin();
    audit.perform().await?;
    audit.conclude()
}
