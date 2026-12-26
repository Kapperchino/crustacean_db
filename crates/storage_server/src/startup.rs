use std::convert::Infallible;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use futures::TryFutureExt;

use crate::{choice::choose, recollection::Recollection};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Step {
    StorageOpened,
    StorageCommitted,
    EncryptionKnown,
    ServerAdded,
    TenantsKnown,
    ServerDurable,
    Recruited,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Seed,
    Recruit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Storage {
    Kept,
    Disposed,
    Closed,
}

impl From<ErrorCode> for Storage {
    fn from(code: ErrorCode) -> Self {
        match code {
            ErrorCode::PLEASE_REBOOT => Self::Kept,
            ErrorCode::WORKER_REMOVED | ErrorCode::RECRUITMENT_FAILED => Self::Disposed,
            _ => Self::Closed,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    Expected,
    Unexpected,
}

impl From<ErrorCode> for End {
    fn from(code: ErrorCode) -> Self {
        match code {
            ErrorCode::WORKER_REMOVED
            | ErrorCode::RECRUITMENT_FAILED
            | ErrorCode::FILE_NOT_FOUND
            | ErrorCode::OPERATION_CANCELLED
            | ErrorCode::REMOTE_KVS_CANCELLED => Self::Expected,
            _ => Self::Unexpected,
        }
    }
}

pub trait Server {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn open_storage(&self) -> Operation<()>;
    fn commit_storage(&self) -> Operation<()>;
    fn count_commit(&self);
    fn learn_encryption(&self) -> Operation<()>;
    fn register(&self);
    fn serve(&self) -> Operation<()>;
    fn abandon(&self);
    fn shut_down(&self);
    fn dispose_storage(&self, fault: &Fault);
    fn close_storage(&self);
    fn report_end(&self, fault: &Fault);
    fn stop_serving(&self);
    fn release_requests(&self);
}

pub trait NewServer: Server {
    fn report(&self, step: Step);
    fn create_folders(&self) -> Result<(), Fault>;
    fn origin(&self) -> Origin;
    fn accept_requests(&self);
    fn join(&self) -> Operation<()>;
    fn adopt_membership(&self);
    fn load_tenants(&self) -> Operation<()>;
    fn adopt_seed(&self);
    fn make_durable(&self);
    fn answer_recruiter(&self);
}

pub trait KnownServer: Server {
    fn report_restart(&self);
    fn never_belonged(&self) -> Operation<()>;
    fn report_disposal(&self);
    fn recollect(&self) -> Operation<Recollection>;
    fn announce_recovery(&self);
    fn adopt_identity(&self, elapsed: f64) -> Result<(), Fault>;
    fn announce(&self);
    fn announced(&self) -> Operation<()>;
    fn report_serving(&self, elapsed: f64);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Living,
    Over,
}

struct Life<S: Server> {
    server: S,
    stage: Stage,
}

impl<S: Server> Life<S> {
    fn new(server: S) -> Self {
        Self {
            server,
            stage: Stage::Living,
        }
    }

    fn end(&mut self, fault: &Fault) -> Operation<()> {
        self.stage = Stage::Over;
        let server = &self.server;
        server.abandon();
        server.shut_down();
        match Storage::from(fault.code) {
            Storage::Kept => {}
            Storage::Disposed => server.dispose_storage(fault),
            Storage::Closed => server.close_storage(),
        }
        if End::from(fault.code) == End::Expected {
            server.report_end(fault);
        }
        server.stop_serving();
        let settled = server.host().pause(0.0, Priority::DEFAULT_DELAY);
        server.release_requests();
        settled
    }

    async fn conclude(&mut self, fault: Fault) -> Result<(), Fault> {
        self.end(&fault).await?;
        match End::from(fault.code) {
            End::Expected => Ok(()),
            End::Unexpected => Err(fault),
        }
    }
}

impl<S: Server> Drop for Life<S> {
    fn drop(&mut self) {
        if self.stage == Stage::Living {
            drop(self.end(&Fault::CANCELLED));
        }
    }
}

async fn yield_now(server: &impl Server) -> Result<(), Fault> {
    server.host().pause(0.0, Priority::DEFAULT_DELAY).await
}

async fn serve(server: &impl Server) -> Result<Infallible, Fault> {
    server.serve().await?;
    Err(Fault::genuine(ErrorCode::INTERNAL_ERROR))
}

async fn join(server: &impl NewServer) -> Result<(), Fault> {
    server.accept_requests();
    server.join().await?;
    server.report(Step::ServerAdded);
    server.adopt_membership();
    server.load_tenants().await?;
    server.report(Step::TenantsKnown);
    Ok(())
}

async fn found(server: &impl NewServer) -> Result<Infallible, Fault> {
    server.open_storage().await?;
    server.report(Step::StorageOpened);
    server.commit_storage().await?;
    server.report(Step::StorageCommitted);
    server.count_commit();
    server.create_folders()?;
    server.learn_encryption().await?;
    server.report(Step::EncryptionKnown);
    match server.origin() {
        Origin::Recruit => join(server).await?,
        Origin::Seed => server.adopt_seed(),
    }
    server.make_durable();
    server.commit_storage().await?;
    server.report(Step::ServerDurable);
    server.count_commit();
    server.register();
    yield_now(server).await?;
    server.answer_recruiter();
    server.report(Step::Recruited);
    serve(server).await
}

pub async fn run_new_server(server: impl NewServer) -> Result<(), Fault> {
    let mut life = Life::new(server);
    match found(&life.server).await {
        Ok(never) => match never {},
        Err(fault) => life.conclude(fault).await,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Standing {
    Member,
    Stranger,
}

async fn standing(server: &impl KnownServer) -> Result<Standing, Fault> {
    choose([Standing::Member, Standing::Stranger].into_iter().map(
        |standing| -> Operation<Standing> {
            let settled = match standing {
                Standing::Member => server.commit_storage(),
                Standing::Stranger => server.never_belonged(),
            };
            Box::pin(settled.map_ok(move |()| standing))
        },
    ))
    .await
}

enum Revival {
    Nothing,
    Served(Infallible),
}

async fn revive(server: &impl KnownServer) -> Result<Revival, Fault> {
    let host = server.host();
    let since = host.now();
    server.report_restart();
    server.open_storage().await?;
    match standing(server).await? {
        Standing::Member => {}
        Standing::Stranger => {
            server.report_disposal();
            Err(Fault::genuine(ErrorCode::WORKER_REMOVED))?;
        }
    }
    server.count_commit();
    server.learn_encryption().await?;
    match server.recollect().await? {
        Recollection::Nothing => {
            server.announce_recovery();
            Ok(Revival::Nothing)
        }
        Recollection::Server => {
            server.adopt_identity(host.now() - since)?;
            server.announce_recovery();
            server.announce();
            yield_now(server).await?;
            server.announced().await?;
            server.register();
            yield_now(server).await?;
            server.report_serving(host.now() - since);
            serve(server).await.map(Revival::Served)
        }
    }
}

pub async fn run_known_server(server: impl KnownServer) -> Result<(), Fault> {
    let mut life = Life::new(server);
    match revive(&life.server).await {
        Ok(Revival::Nothing) => {
            life.stage = Stage::Over;
            Ok(())
        }
        Ok(Revival::Served(never)) => match never {},
        Err(fault) => life.conclude(fault).await,
    }
}
