use std::rc::Rc;

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    term::{Farewell, attend},
};

use crate::{rejoining::Primacy, service::Reach};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    Region,
    Satellite,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Commission {
    Open,
    Stopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Inheritance {
    pub primacy: Primacy,
    pub place: Place,
    pub commission: Commission,
    pub source_routers: usize,
    pub wanted_tags: usize,
    pub unrecovered_before: Version,
    pub recover_at: Version,
    pub known_committed: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Route {
    Nothing,
    Routers,
    Logs,
}

impl Inheritance {
    fn is_whole(&self) -> bool {
        self.primacy == Primacy::Primary || self.source_routers == 0
    }

    pub fn route(&self) -> Option<Route> {
        let is_missing =
            self.commission == Commission::Open && self.unrecovered_before <= self.recover_at;
        (self.is_whole() && is_missing).then_some(
            match (self.source_routers, self.place, self.wanted_tags) {
                (1.., Place::Region, _) => Route::Routers,
                (_, _, 1..) => Route::Logs,
                (_, _, 0) => Route::Nothing,
            },
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    Founded,
    Inherited,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Completion {
    Awaited,
    Announced,
}

pub trait LogRecruit: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn begin(&self);
    fn origin(&self) -> Origin;
    fn check_removal(&self) -> Result<(), Fault>;
    fn inherit(&self);
    fn found(&self) -> Operation<()>;
    fn report_recovery(&self);
    fn completion(&self) -> Completion;
    fn follow_log_system(&self);
    fn open(&self);
    fn inheritance(&self) -> Inheritance;
    fn demand_health_checks(&self);
    fn release_health_checks(&self);
    fn pull(&self, route: Route) -> Operation<()>;
    fn adopt_recovery_version(&self);
    fn catch_up(&self);
    fn answer_recovery(&self);
    fn complete(&self);
    fn duty(&self) -> Operation<()>;
    fn refuse(&self);
    fn accept(&self);
    fn remove(&self) -> Result<(), Fault>;
    fn serve(&self, reach: Reach) -> Operation<()>;
}

struct Candidate<L>(Rc<L>);

impl<L: LogRecruit> Farewell<Reach> for Candidate<L> {
    fn part(&self, outcome: Result<Reach, Fault>) -> Result<Reach, Fault> {
        outcome.inspect_err(|_| self.0.refuse())
    }
}

pub async fn recruit(log: impl LogRecruit) -> Result<(), Fault> {
    log.begin();
    let log = Rc::new(log);
    let candidate = Rc::new(Candidate(log.clone()));
    match attend(candidate, prepare(log.as_ref())).await {
        Ok(reach) => {
            log.accept();
            log.serve(reach).await
        }
        Err(fault) if fault.code == ErrorCode::WORKER_REMOVED => {
            log.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
            log.remove()
        }
        Err(fault) => Err(fault),
    }
}

async fn prepare(log: &impl LogRecruit) -> Result<Reach, Fault> {
    log.check_removal()?;
    let reach = match log.origin() {
        Origin::Founded => {
            log.found().await?;
            check_completion(log)?;
            log.open();
            log.complete();
            Reach::Unrecovered
        }
        Origin::Inherited => {
            log.inherit();
            log.found().await?;
            log.report_recovery();
            check_completion(log)?;
            log.follow_log_system();
            log.open();
            let reach = recover(log).await?;
            if log.inheritance().is_whole() {
                log.catch_up();
            }
            check_completion(log)?;
            log.answer_recovery();
            reach
        }
    };
    log.duty().await?;
    Ok(reach)
}

fn check_completion(log: &impl LogRecruit) -> Result<(), Fault> {
    match log.completion() {
        Completion::Awaited => Ok(()),
        Completion::Announced => Err(Fault::genuine(ErrorCode::WORKER_REMOVED)),
    }
}

async fn recover(log: &impl LogRecruit) -> Result<Reach, Fault> {
    let inheritance = log.inheritance();
    match inheritance.route() {
        None => Ok(Reach::Unrecovered),
        Some(route) => {
            match route {
                Route::Nothing => {}
                Route::Routers => pull(log, route).await?,
                Route::Logs => {
                    (inheritance.unrecovered_before > inheritance.known_committed)
                        .then_some(())
                        .ok_or_else(|| {
                            Fault::violated("only what was not known to be committed is pulled")
                        })?;
                    pull(log, route).await?;
                }
            }
            log.adopt_recovery_version();
            Ok(Reach::Recovered)
        }
    }
}

async fn pull(log: &impl LogRecruit, route: Route) -> Result<(), Fault> {
    log.demand_health_checks();
    log.pull(route).await?;
    log.release_health_checks();
    Ok(())
}
