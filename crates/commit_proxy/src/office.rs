use std::{ops::ControlFlow, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    calls::{Duty, serve},
    event::Severity,
    fault::Fault,
    host::Operation,
    term::{Farewell, serve_term},
};

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct MemoryRule {
    pub hard_limit: i64,
    pub server_limit: i64,
    pub share: f64,
    pub scale: f64,
}

impl MemoryRule {
    pub fn limit(&self) -> i64 {
        match self.server_limit {
            1.. => {
                let share = self.server_limit as f64 * self.share / self.scale;
                self.hard_limit.min(share as i64)
            }
            _ => self.hard_limit,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct BatchRule {
    pub least: i32,
    pub most: i32,
    pub base: f64,
    pub power: f64,
}

impl BatchRule {
    pub fn bytes(&self, proxies: usize) -> i32 {
        let scaled = self.base * (proxies as f64).powf(self.power);
        f64::from(self.least).max(scaled).min(f64::from(self.most)) as i32
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Era {
    Foreign,
    Recovering,
    Accepting,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Readiness {
    Waiting,
    Ready,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Load {
    Empty,
    Filled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pipeline {
    Idle,
    Committing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listing {
    Listed,
    Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Roll {
    pub listing: Listing,
    pub recruited: u64,
    pub published: u64,
    pub known: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Call {
    News,
    Failure,
    Batch,
    Snapshot,
    Exclusion,
    State,
}

pub trait ProxyOffice: 'static {
    fn enter(&self);
    fn leave(&self);
    fn readiness(&self) -> Readiness;
    fn own_news(&self) -> Operation<()>;
    fn open(&self) -> Result<(), Fault>;
    fn recovered(&self) -> Operation<()>;
    fn begin_batching(&self);
    fn listen(&self, call: Call) -> Operation<()>;
    fn follow_news(&self);
    fn era(&self) -> Era;
    fn adopt_log_system(&self) -> Result<(), Fault>;
    fn adopt_latency_bands(&self);
    fn load(&self) -> Load;
    fn pipeline(&self) -> Pipeline;
    fn commit(&self);
    fn skip_batch(&self);
    fn take_snapshot(&self);
    fn check_exclusion(&self);
    fn receive_state(&self);

    fn roll(&self) -> Roll;
    fn adopt_news(&self);
    fn news(&self) -> Operation<()>;
    fn report_end(&self, severity: Severity, fault: &Fault);
}

struct Presence<O: ProxyOffice>(Rc<O>);

impl<O: ProxyOffice> Presence<O> {
    fn enter(office: Rc<O>) -> Self {
        office.enter();
        Self(office)
    }
}

impl<O: ProxyOffice> Drop for Presence<O> {
    fn drop(&mut self) {
        self.0.leave();
    }
}

impl<O: ProxyOffice> Duty for Presence<O> {
    type Call = Call;

    const CALLS: &'static [Call] = &[
        Call::News,
        Call::Failure,
        Call::Batch,
        Call::Snapshot,
        Call::Exclusion,
        Call::State,
    ];

    fn listen(&self, call: Call) -> Operation<()> {
        self.0.listen(call)
    }

    fn answer(&self, call: Call) -> Result<ControlFlow<()>, Fault> {
        let Self(office) = self;
        match call {
            Call::Failure => {}
            Call::News => {
                office.follow_news();
                match office.era() {
                    Era::Foreign => {}
                    Era::Recovering | Era::Accepting => office.adopt_log_system()?,
                }
                office.adopt_latency_bands();
            }
            Call::Batch => match (office.load(), office.era(), office.pipeline()) {
                (Load::Filled, _, _) | (Load::Empty, Era::Accepting, Pipeline::Idle) => {
                    office.commit()
                }
                (Load::Empty, _, _) => office.skip_batch(),
            },
            Call::Snapshot => office.take_snapshot(),
            Call::Exclusion => office.check_exclusion(),
            Call::State => office.receive_state(),
        }
        Ok(ControlFlow::Continue(()))
    }
}

async fn work<O: ProxyOffice>(office: Rc<O>) -> Result<(), Fault> {
    let presence = Presence::enter(office);
    let Presence(office) = &presence;
    while office.readiness() == Readiness::Waiting {
        office.own_news().await?;
    }
    office.open()?;
    office.recovered().await?;
    office.begin_batching();
    serve(&presence).await
}

async fn follow_news<O: ProxyOffice>(office: Rc<O>) -> Result<(), Fault> {
    let mut seen = Listing::Missing;
    loop {
        let roll = office.roll();
        match (roll.listing, seen) {
            (Listing::Missing, _) if roll.published >= roll.recruited => {
                Err(Fault::genuine(ErrorCode::WORKER_REMOVED))?
            }
            (Listing::Missing, Listing::Listed) => {}
            (Listing::Listed, _) | (Listing::Missing, Listing::Missing) => {
                if roll.published >= roll.known {
                    office.adopt_news();
                }
            }
        }
        seen = match (roll.listing, seen) {
            (Listing::Missing, Listing::Missing) => Listing::Missing,
            _ => Listing::Listed,
        };
        office.news().await?;
    }
}

struct Desk<O: ProxyOffice>(Rc<O>);

impl<O: ProxyOffice> Farewell for Desk<O> {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        match outcome {
            Ok(()) => Ok(()),
            Err(fault) => {
                let severity = match fault.code {
                    ErrorCode::FAILED_TO_PROGRESS => Severity::Alarm,
                    _ => Severity::Info,
                };
                self.0.report_end(severity, &fault);
                match fault.code {
                    ErrorCode::WORKER_REMOVED
                    | ErrorCode::TLOG_STOPPED
                    | ErrorCode::TLOG_FAILED
                    | ErrorCode::COORDINATORS_CHANGED
                    | ErrorCode::COORDINATED_STATE_CONFLICT
                    | ErrorCode::NEW_COORDINATORS_TIMED_OUT
                    | ErrorCode::FAILED_TO_PROGRESS => Ok(()),
                    _ => Err(fault),
                }
            }
        }
    }
}

pub async fn hold_office(office: impl ProxyOffice) -> Result<(), Fault> {
    let office = Rc::new(office);
    let desk = Rc::new(Desk(office.clone()));
    serve_term(desk, work(office.clone()), follow_news(office)).await
}
