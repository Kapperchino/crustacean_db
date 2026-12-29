use std::rc::Rc;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::Operation,
    term::{Farewell, attend},
};
use futures::future::pending;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Ambition {
    Never,
    Reluctant,
    Willing,
}

pub trait Process: 'static {
    fn prepare(&self) -> Result<(), Fault>;
    fn begin(&self) -> Result<(), Fault>;
    fn lock_folder(&self) -> Operation<()>;
    fn check_software(&self) -> Operation<()>;
    fn configuration(&self) -> Option<Operation<()>>;
    fn introduce(&self) -> Result<(), Fault>;
    fn ambition(&self) -> Ambition;
    fn watch_leader(&self, ambition: Ambition);
    fn serve(&self) -> Result<(), Fault>;
    fn work(&self) -> Operation<()>;
    fn dismiss(&self);
    fn explained(&self, fault: Fault) -> Fault;
    fn report_zombie(&self, fault: &Fault);
}

struct Host<P>(Rc<P>);

impl<P: Process> Farewell for Host<P> {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        outcome.inspect_err(|_| self.0.dismiss())
    }
}

async fn run(process: &impl Process) -> Result<(), Fault> {
    process.begin()?;
    process.lock_folder().await?;
    process.check_software().await?;
    if let Some(configuration) = process.configuration() {
        configuration.await?;
    }
    process.introduce()?;
    process.watch_leader(process.ambition());
    process.serve()?;
    process.work().await?;
    Err(Fault::violated("a process never ends by itself"))
}

pub async fn run_process(process: impl Process) -> Result<(), Fault> {
    process.prepare()?;
    let process = Rc::new(process);
    let host = Rc::new(Host(process.clone()));
    match attend(host, run(process.as_ref())).await {
        Ok(()) => Ok(()),
        Err(fault) => {
            let explained = process.explained(fault);
            match fault.code {
                ErrorCode::INVALID_CLUSTER_ID => {
                    process.report_zombie(&fault);
                    pending().await
                }
                _ => Err(explained),
            }
        }
    }
}
