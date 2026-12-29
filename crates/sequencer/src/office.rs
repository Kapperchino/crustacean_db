use std::ops::ControlFlow;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    calls::{Duty, serve},
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    priority::Priority,
};

const SLOW_FAREWELL: Site = Site {
    component: "masterserver",
    number: 438,
};
const FAREWELL_DELAY: f64 = 5.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Controller {
    Unknown,
    Agreed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Deadline {
    Ahead,
    Passed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tenure {
    Current,
    Replaced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Call {
    News,
    Failure,
}

pub trait MasterOffice: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn controller(&self) -> Controller;
    fn controller_news(&self) -> Operation<()>;
    fn deadline(&self) -> Deadline;
    fn report_overdue(&self);
    fn enter(&self);
    fn listen(&self, call: Call) -> Operation<()>;
    fn follow_news(&self);
    fn tenure(&self) -> Tenure;
    fn report_replaced(&self);
    fn forget_queued(&self);
    fn report_end(&self, fault: &Fault);
}

enum Search {
    Searching,
    Found,
    GivenUp,
}

impl From<Controller> for Search {
    fn from(controller: Controller) -> Self {
        match controller {
            Controller::Unknown => Self::Searching,
            Controller::Agreed => Self::Found,
        }
    }
}

pub async fn hold_office(office: impl MasterOffice) -> Result<(), Fault> {
    let mut search = Search::from(office.controller());
    while let Search::Searching = search {
        office.controller_news().await?;
        search = match office.deadline() {
            Deadline::Passed => Search::GivenUp,
            Deadline::Ahead => Search::from(office.controller()),
        };
    }
    match search {
        Search::Searching | Search::GivenUp => {
            office.report_overdue();
            Ok(())
        }
        Search::Found => {
            office.enter();
            let outcome = govern(&office).await;
            office.host().pause(0.0, Priority::DEFAULT_DELAY).await?;
            office.forget_queued();
            match outcome {
                Err(fault) if is_expected(fault.code) => {
                    office.report_end(&fault);
                    Ok(())
                }
                outcome => outcome,
            }
        }
    }
}

struct Governing<'a, O>(&'a O);

impl<O: MasterOffice> Duty for Governing<'_, O> {
    type Call = Call;

    const CALLS: &'static [Call] = &[Call::News, Call::Failure];

    fn listen(&self, call: Call) -> Operation<()> {
        self.0.listen(call)
    }

    fn answer(&self, call: Call) -> Result<ControlFlow<()>, Fault> {
        match call {
            Call::Failure => Err(Fault::violated("a master's work does not end by itself")),
            Call::News => {
                self.0.follow_news();
                Ok(match self.0.tenure() {
                    Tenure::Current => ControlFlow::Continue(()),
                    Tenure::Replaced => ControlFlow::Break(()),
                })
            }
        }
    }
}

async fn govern(office: &impl MasterOffice) -> Result<(), Fault> {
    serve(&Governing(office)).await?;
    office.report_replaced();
    let host = office.host();
    if host.misbehaves(SLOW_FAREWELL, Odds::Usual) {
        host.pause(FAREWELL_DELAY, Priority::DEFAULT_DELAY).await?;
    }
    Err(Fault::genuine(ErrorCode::WORKER_REMOVED))
}

fn is_expected(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::TLOG_STOPPED
            | ErrorCode::TLOG_FAILED
            | ErrorCode::COMMIT_PROXY_FAILED
            | ErrorCode::GRV_PROXY_FAILED
            | ErrorCode::RESOLVER_FAILED
            | ErrorCode::BACKUP_WORKER_FAILED
            | ErrorCode::RECRUITMENT_FAILED
            | ErrorCode::NO_MORE_SERVERS
            | ErrorCode::CLUSTER_RECOVERY_FAILED
            | ErrorCode::COORDINATED_STATE_CONFLICT
            | ErrorCode::MASTER_MAX_VERSIONS_IN_FLIGHT
            | ErrorCode::WORKER_REMOVED
            | ErrorCode::NEW_COORDINATORS_TIMED_OUT
            | ErrorCode::BROKEN_PROMISE
    )
}
