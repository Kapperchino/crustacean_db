use crustacean_core::error::ErrorCode;
use crustacean_runtime::{calls::next_call, fault::Fault, host::Operation};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Distributor {
    Present,
    Absent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Changed(Distributor),
    Due(Distributor),
    Measured,
    Failed(ErrorCode),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Move {
    Idle,
    AskAtOnce,
    Ask,
    AskLater,
    Fail,
}

impl Move {
    pub fn at_start(distributor: Distributor) -> Self {
        match distributor {
            Distributor::Present => Self::AskAtOnce,
            Distributor::Absent => Self::Idle,
        }
    }

    pub fn after(event: Event) -> Self {
        match event {
            Event::Changed(distributor) => Self::at_start(distributor),
            Event::Due(Distributor::Present) => Self::Ask,
            Event::Due(Distributor::Absent) => Self::Idle,
            Event::Measured | Event::Failed(ErrorCode::TIMED_OUT | ErrorCode::DD_NOT_FOUND) => {
                Self::AskLater
            }
            Event::Failed(_) => Self::Fail,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Call {
    News,
    Due,
    Reply,
}

const CALLS: [Call; 3] = [Call::News, Call::Due, Call::Reply];

pub trait DistributorDesk: 'static {
    fn distributor(&self) -> Distributor;
    fn listen(&self, call: Call) -> Operation<()>;
    fn report_news(&self);
    fn report_failure(&self, fault: Fault);
    fn keep_size(&self) -> Result<(), Fault>;
    fn make(&self, next: Move);
}

pub async fn follow_distributor(desk: impl DistributorDesk) -> Result<(), Fault> {
    let mut next = Move::at_start(desk.distributor());
    loop {
        desk.make(next);
        let (call, heard) = next_call(&CALLS, |call| desk.listen(call)).await;
        next = match heard.and_then(|()| attend_to(&desk, call)) {
            Ok(event) => Move::after(event),
            Err(fault) => {
                desk.report_failure(fault);
                match Move::after(Event::Failed(fault.code)) {
                    Move::Fail => Err(fault),
                    next => Ok(next),
                }?
            }
        };
    }
}

fn attend_to(desk: &impl DistributorDesk, call: Call) -> Result<Event, Fault> {
    match call {
        Call::News => {
            desk.report_news();
            Ok(Event::Changed(desk.distributor()))
        }
        Call::Due => Ok(Event::Due(desk.distributor())),
        Call::Reply => desk.keep_size().map(|()| Event::Measured),
    }
}
