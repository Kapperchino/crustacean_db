use std::{ops::ControlFlow, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    calls::{Duty, serve},
    fault::Fault,
    host::Operation,
    term::{Farewell, serve_term},
};

use crate::tenure::{Ending, Standing};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Readiness {
    Waiting,
    Ready,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Call {
    News,
    Failure,
}

pub trait ProxyOffice: 'static {
    fn enter(&self);
    fn leave(&self);
    fn readiness(&self) -> Readiness;
    fn news(&self) -> Operation<()>;
    fn open(&self) -> Result<(), Fault>;
    fn listen(&self, call: Call) -> Operation<()>;
    fn adopt_news(&self) -> Result<(), Fault>;
    fn standing(&self) -> Standing;
    fn report_end(&self, fault: &Fault);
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

    const CALLS: &'static [Call] = &[Call::News, Call::Failure];

    fn listen(&self, call: Call) -> Operation<()> {
        self.0.listen(call)
    }

    fn answer(&self, call: Call) -> Result<ControlFlow<()>, Fault> {
        match call {
            Call::News => self.0.adopt_news()?,
            Call::Failure => {}
        }
        Ok(ControlFlow::Continue(()))
    }
}

async fn work<O: ProxyOffice>(office: Rc<O>) -> Result<(), Fault> {
    let presence = Presence::enter(office);
    while presence.0.readiness() == Readiness::Waiting {
        presence.0.news().await?;
    }
    presence.0.open()?;
    serve(&presence).await
}

async fn await_removal<O: ProxyOffice>(office: Rc<O>) -> Result<(), Fault> {
    while office.standing() == Standing::Serving {
        office.news().await?;
    }
    Err(Fault::genuine(ErrorCode::WORKER_REMOVED))
}

struct Desk<O: ProxyOffice>(Rc<O>);

impl<O: ProxyOffice> Farewell for Desk<O> {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        match outcome {
            Ok(()) => Ok(()),
            Err(fault) => {
                self.0.report_end(&fault);
                match (fault.code, Ending::from(fault.code)) {
                    (ErrorCode::BROKEN_PROMISE, _) => Err(Fault::violated(
                        "a proxy's broken promises are named by their cause",
                    )),
                    (_, Ending::Expected) => Ok(()),
                    (_, Ending::Unexpected) => Err(fault),
                }
            }
        }
    }
}

pub async fn hold_office(office: impl ProxyOffice) -> Result<(), Fault> {
    let office = Rc::new(office);
    let desk = Rc::new(Desk(office.clone()));
    serve_term(desk, work(office.clone()), await_removal(office)).await
}
