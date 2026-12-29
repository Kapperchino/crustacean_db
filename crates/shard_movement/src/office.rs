use std::{ops::ControlFlow, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    calls::{Duty, serve},
    fault::Fault,
    host::Operation,
    term::{Farewell, attend},
};

use crate::reasons::{CONFIGURATION_CHANGED, DESTINATION_NOT_FOUND, MOVE_CANCELLED};

pub const EXPECTED_ENDS: [ErrorCode; 9] = [
    ErrorCode::WORKER_REMOVED,
    ErrorCode::BROKEN_PROMISE,
    ErrorCode::OPERATION_CANCELLED,
    ErrorCode::PLEASE_REBOOT,
    ErrorCode::MOVE_KEYS_CONFLICT,
    MOVE_CANCELLED,
    DESTINATION_NOT_FOUND,
    CONFIGURATION_CHANGED,
    ErrorCode::AUDIT_STORAGE_FAILED,
];

const TOO_FEW_TEAMS: usize = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Call {
    Failure,
    Halt,
    Metrics,
    Snapshot,
    Exclusion,
    WigglerState,
    Audit,
    TenantsOverQuota,
}

pub trait DistributorOffice: 'static {
    fn open(&self) -> Result<(), Fault>;
    fn listen(&self, call: Call) -> Operation<()>;
    fn halt(&self);
    fn answer(&self, call: Call) -> Result<(), Fault>;
    fn report_death(&self, fault: &Fault);
    fn report_error(&self, fault: &Fault);
}

struct Desk<O>(O);

impl<O: DistributorOffice> Duty for Desk<O> {
    type Call = Call;

    const CALLS: &'static [Call] = &[
        Call::Failure,
        Call::Halt,
        Call::Metrics,
        Call::Snapshot,
        Call::Exclusion,
        Call::WigglerState,
        Call::Audit,
        Call::TenantsOverQuota,
    ];

    fn listen(&self, call: Call) -> Operation<()> {
        self.0.listen(call)
    }

    fn answer(&self, call: Call) -> Result<ControlFlow<()>, Fault> {
        match call {
            Call::Failure => Err(Fault::violated("data distribution does not end by itself")),
            Call::Halt => {
                self.0.halt();
                Ok(ControlFlow::Break(()))
            }
            call => self.0.answer(call).map(ControlFlow::Continue),
        }
    }
}

impl<O: DistributorOffice> Farewell for Desk<O> {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        outcome.or_else(|fault| match EXPECTED_ENDS.contains(&fault.code) {
            true => {
                self.0.report_death(&fault);
                Ok(())
            }
            false => {
                self.0.report_error(&fault);
                Err(fault)
            }
        })
    }
}

pub async fn hold_office(office: impl DistributorOffice) -> Result<(), Fault> {
    let desk = Rc::new(Desk(office));
    attend(desk.clone(), async {
        desk.0.open()?;
        serve(desk.as_ref()).await
    })
    .await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Safety {
    Unsafe,
    Safe,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Progress {
    Begun,
    WithoutTeams,
    TooFewTeams,
    Finished,
}

pub trait ExclusionDesk: 'static {
    fn report(&self, progress: Progress);
    fn find_servers(&self) -> Operation<()>;
    fn teams(&self) -> Option<usize>;
    fn weigh(&self) -> Result<Safety, Fault>;
    fn answer(&self, safety: Safety);
}

pub async fn check_exclusion(desk: impl ExclusionDesk) -> Result<(), Fault> {
    desk.report(Progress::Begun);
    desk.find_servers().await?;
    let safety = match desk.teams() {
        None => {
            desk.report(Progress::WithoutTeams);
            Safety::Unsafe
        }
        Some(..=TOO_FEW_TEAMS) => {
            desk.report(Progress::TooFewTeams);
            Safety::Unsafe
        }
        Some(_) => {
            let safety = desk.weigh()?;
            desk.report(Progress::Finished);
            safety
        }
    };
    desk.answer(safety);
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Extent {
    Everything,
    MiddleOnly,
}

pub trait MetricsDesk: 'static {
    fn ask(&self) -> Operation<()>;
    fn extent(&self) -> Extent;
    fn sizes(&self) -> Vec<i64>;
    fn answer(&self);
    fn answer_middle(&self, size: i64);
    fn refuse(&self, fault: &Fault);
}

pub fn middle(mut sizes: Vec<i64>) -> i64 {
    match sizes.len() / 2 {
        0 => sizes.first().copied().unwrap_or(0),
        half => *sizes.select_nth_unstable(half).1,
    }
}

pub async fn answer_metrics(desk: impl MetricsDesk) -> Result<(), Fault> {
    match (desk.ask().await, desk.extent()) {
        (Err(fault), _) => desk.refuse(&fault),
        (Ok(()), Extent::Everything) => desk.answer(),
        (Ok(()), Extent::MiddleOnly) => desk.answer_middle(middle(desk.sizes())),
    }
    Ok(())
}
