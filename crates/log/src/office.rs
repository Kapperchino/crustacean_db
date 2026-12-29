use std::{ops::ControlFlow, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    calls::{Duty, serve},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    term::{Farewell, attend},
};

const DISK_GRACE: f64 = 0.000001;
const SPILLING_DELAY: f64 = 10.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Beginning {
    Fresh,
    Restored,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Activity {
    Active,
    Superseded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Fate {
    Kept,
    Destroyed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Call {
    Recruitment,
    Failure,
    Activity,
}

pub trait SharedLogOffice: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn open_storage(&self) -> Operation<()>;
    fn beginning(&self) -> Beginning;
    fn restore(&self) -> Operation<()>;
    fn found(&self) -> Operation<()>;
    fn announce_recovery(&self);
    fn begin_work(&self);
    fn listen(&self, call: Call) -> Operation<()>;
    fn recruit(&self) -> Result<(), Fault>;
    fn activity(&self) -> Activity;
    fn take_over(&self);
    fn step_back(&self);
    fn follow_activity(&self);
    fn terminate(&self, fault: &Fault);
    fn refuse_recruits(&self);
    fn abandon_recoveries(&self);
    fn close_storage(&self, fate: Fate);
    fn report_end(&self, fault: &Fault);
}

struct Desk<O>(Rc<O>);

impl<O: SharedLogOffice> Duty for Desk<O> {
    type Call = Call;

    const CALLS: &'static [Call] = &[Call::Recruitment, Call::Failure, Call::Activity];

    fn listen(&self, call: Call) -> Operation<()> {
        self.0.listen(call)
    }

    fn answer(&self, call: Call) -> Result<ControlFlow<()>, Fault> {
        match call {
            Call::Recruitment => self.0.recruit()?,
            Call::Failure => Err(Fault::INTERNAL)?,
            Call::Activity => {
                match self.0.activity() {
                    Activity::Active => self.0.take_over(),
                    Activity::Superseded => self.0.step_back(),
                }
                self.0.follow_activity();
            }
        }
        Ok(ControlFlow::Continue(()))
    }
}

impl<O: SharedLogOffice> Farewell for Desk<O> {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        let office = &self.0;
        match outcome {
            Ok(()) => Ok(()),
            Err(fault) => {
                office.terminate(&fault);
                office.announce_recovery();
                office.refuse_recruits();
                office.abandon_recoveries();
                match fault.code {
                    ErrorCode::WORKER_REMOVED | ErrorCode::RECRUITMENT_FAILED => {
                        office.close_storage(Fate::Destroyed);
                        office.report_end(&fault);
                        Ok(())
                    }
                    ErrorCode::FILE_NOT_FOUND => {
                        office.close_storage(Fate::Kept);
                        office.report_end(&fault);
                        Ok(())
                    }
                    _ => {
                        office.close_storage(Fate::Kept);
                        Err(fault)
                    }
                }
            }
        }
    }
}

pub async fn hold_office(office: impl SharedLogOffice) -> Result<(), Fault> {
    let office = Rc::new(office);
    let desk = Rc::new(Desk(office.clone()));
    attend(desk.clone(), work(office, desk)).await
}

async fn work<O: SharedLogOffice>(office: Rc<O>, desk: Rc<Desk<O>>) -> Result<(), Fault> {
    office.open_storage().await?;
    match office.beginning() {
        Beginning::Restored => office.restore().await?,
        Beginning::Fresh => office.found().await?,
    }
    office
        .host()
        .pause(DISK_GRACE, Priority::DEFAULT_DELAY)
        .await?;
    office.announce_recovery();
    office.begin_work();
    serve(desk.as_ref()).await
}

pub trait IdleLog: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn activity(&self) -> Activity;
    fn spill(&self);
    fn report_active(&self);
}

pub async fn spill_when_idle(log: impl IdleLog) -> Result<(), Fault> {
    log.host()
        .pause(SPILLING_DELAY, Priority::DEFAULT_DELAY)
        .await?;
    match log.activity() {
        Activity::Active => log.report_active(),
        Activity::Superseded => log.spill(),
    }
    Ok(())
}
