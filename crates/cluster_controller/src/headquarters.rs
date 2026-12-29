use std::ops::ControlFlow;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    calls::{Duty, serve},
    fault::Fault,
    host::Operation,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Call {
    Failure,
    Database,
    Storage,
    BlobWorker,
    Registration,
    Workers,
    ClientWorkers,
    Ping,
    Master,
    Health,
    ServerInfo,
    Defeat,
    Greeting,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum End {
    Stopped,
    Replaced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Supply {
    Unknown,
    Known,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Need {
    Ordinary,
    Critical,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Vacancy {
    Storage,
    BlobWorker,
}

pub trait Headquarters: 'static {
    fn open(&self);
    fn listen(&self, call: Call) -> Operation<()>;
    fn failure(&self) -> Option<Fault>;
    fn end(&self, end: End);
    fn end_failed(&self, fault: &Fault);

    fn open_database(&self);
    fn register_worker(&self);
    fn list_workers(&self);
    fn list_client_workers(&self);
    fn ping_workers(&self);
    fn register_master(&self);
    fn record_health(&self);
    fn send_server_info(&self);
    fn greet(&self);

    fn supply(&self) -> Supply;
    fn need(&self, vacancy: Vacancy) -> Need;
    fn fill(&self, vacancy: Vacancy) -> Result<(), Fault>;
    fn postpone(&self, vacancy: Vacancy, fault: &Fault);
    fn report_unfilled(&self, vacancy: Vacancy, fault: &Fault);
}

pub async fn command(headquarters: impl Headquarters) -> Result<(), Fault> {
    headquarters.open();
    serve(&Command(headquarters)).await
}

struct Command<H>(H);

impl<H: Headquarters> Duty for Command<H> {
    type Call = Call;

    const CALLS: &'static [Call] = &[
        Call::Failure,
        Call::Database,
        Call::Storage,
        Call::BlobWorker,
        Call::Registration,
        Call::Workers,
        Call::ClientWorkers,
        Call::Ping,
        Call::Master,
        Call::Health,
        Call::ServerInfo,
        Call::Defeat,
        Call::Greeting,
    ];

    fn listen(&self, call: Call) -> Operation<()> {
        self.0.listen(call)
    }

    fn answer(&self, call: Call) -> Result<ControlFlow<()>, Fault> {
        let Self(headquarters) = self;
        match call {
            Call::Failure => {
                self.stop();
                Ok(ControlFlow::Break(()))
            }
            Call::Defeat => {
                headquarters.end(End::Replaced);
                Ok(ControlFlow::Break(()))
            }
            _ => self.attend(call).map(ControlFlow::Continue),
        }
    }
}

impl<H: Headquarters> Command<H> {
    fn stop(&self) {
        match self.0.failure() {
            Some(fault) if fault.code != ErrorCode::RESTART_CLUSTER_CONTROLLER => {
                self.0.end_failed(&fault)
            }
            _ => self.0.end(End::Stopped),
        }
    }

    fn attend(&self, call: Call) -> Result<(), Fault> {
        let Self(headquarters) = self;
        match call {
            Call::Failure | Call::Defeat => {}
            Call::Database => headquarters.open_database(),
            Call::Storage => self.recruit(Vacancy::Storage)?,
            Call::BlobWorker => self.recruit(Vacancy::BlobWorker)?,
            Call::Registration => headquarters.register_worker(),
            Call::Workers => headquarters.list_workers(),
            Call::ClientWorkers => headquarters.list_client_workers(),
            Call::Ping => headquarters.ping_workers(),
            Call::Master => headquarters.register_master(),
            Call::Health => headquarters.record_health(),
            Call::ServerInfo => headquarters.send_server_info(),
            Call::Greeting => headquarters.greet(),
        }
        Ok(())
    }

    fn recruit(&self, vacancy: Vacancy) -> Result<(), Fault> {
        let Self(headquarters) = self;
        let filled = match (headquarters.supply(), headquarters.need(vacancy)) {
            (Supply::Unknown, Need::Ordinary) => Err(Fault::genuine(ErrorCode::NO_MORE_SERVERS)),
            (Supply::Unknown, Need::Critical) | (Supply::Known, _) => headquarters.fill(vacancy),
        };
        match filled {
            Err(fault) if fault.code == ErrorCode::NO_MORE_SERVERS => {
                headquarters.postpone(vacancy, &fault);
                Ok(())
            }
            Err(fault) => {
                headquarters.report_unfilled(vacancy, &fault);
                Err(fault)
            }
            Ok(()) => Ok(()),
        }
    }
}
