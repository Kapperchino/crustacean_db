use std::{ops::ControlFlow, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    calls::next_call,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    term::{Farewell, attend},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Throne {
    Ours,
    Another,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Persistence {
    Standing,
    Replaced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Connection {
    Untried,
    Proven,
}

pub trait Candidate: 'static {
    fn stand(&self, connection: Connection);
    fn throne(&self) -> Throne;
    fn throne_change(&self) -> Operation<()>;
    fn defeat(&self) -> Operation<()>;
    fn replacement(&self) -> Operation<()>;
    fn persistence(&self) -> Persistence;
    fn take_office(&self);
    fn rule(&self) -> Operation<()>;
    fn report_reign_end(&self, fault: &Fault);
    fn report_candidacy_end(&self, fault: &Fault);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Call {
    ThroneChange,
    Defeat,
    Replacement,
}

struct Reign<C>(Rc<C>);

impl<C: Candidate> Farewell for Reign<C> {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        outcome.inspect_err(|fault| self.0.report_reign_end(fault))
    }
}

struct Campaign<C>(Rc<C>);

impl<C: Candidate> Farewell<Persistence> for Campaign<C> {
    fn part(&self, outcome: Result<Persistence, Fault>) -> Result<Persistence, Fault> {
        outcome.inspect_err(|fault| self.0.report_candidacy_end(fault))
    }
}

async fn campaign(
    candidate: &impl Candidate,
    connection: Connection,
) -> Result<Persistence, Fault> {
    candidate.stand(connection);
    let mut campaign = ControlFlow::Continue(());
    while campaign.is_continue() && candidate.throne() == Throne::Another {
        let listen = |call| match call {
            Call::ThroneChange => candidate.throne_change(),
            Call::Defeat => candidate.defeat(),
            Call::Replacement => candidate.replacement(),
        };
        let calls = [Call::ThroneChange, Call::Defeat, Call::Replacement];
        let (call, outcome) = next_call(&calls, listen).await;
        outcome?;
        campaign = match call {
            Call::ThroneChange => Ok(ControlFlow::Continue(())),
            Call::Replacement => Ok(ControlFlow::Break(())),
            Call::Defeat => Err(Fault::violated("a candidacy does not end by itself")),
        }?;
    }
    Ok(candidate.persistence())
}

pub async fn seek_office(candidate: impl Candidate) -> Result<(), Fault> {
    let candidate = Rc::new(candidate);
    let mut connection = Connection::Untried;
    loop {
        let running = Rc::new(Campaign(candidate.clone()));
        match attend(running, campaign(candidate.as_ref(), connection)).await? {
            Persistence::Replaced => {}
            Persistence::Standing => {
                connection = Connection::Proven;
                candidate.take_office();
                attend(Rc::new(Reign(candidate.clone())), candidate.rule()).await?;
            }
        }
    }
}

pub trait Elections: 'static {
    fn hold(&self) -> Result<Operation<()>, Fault>;
}

pub async fn keep_seeking(elections: impl Elections) -> Result<(), Fault> {
    loop {
        let outcome = match elections.hold() {
            Ok(election) => election.await,
            Err(fault) => Err(fault),
        };
        outcome.or_else(|fault| match fault.code {
            ErrorCode::COORDINATORS_CHANGED => Ok(()),
            _ => Err(fault),
        })?;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mail {
    Empty,
    Waiting,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct ReplacementPace {
    pub check: f64,
    pub grace: f64,
}

pub trait Letterbox: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn mail(&self) -> Mail;
    fn pace(&self) -> ReplacementPace;
}

pub async fn await_replacement(letterbox: impl Letterbox) -> Result<(), Fault> {
    let host = letterbox.host();
    while letterbox.mail() == Mail::Empty {
        let check = letterbox.pace().check;
        host.pause(check, Priority::DEFAULT_DELAY).await?;
    }
    host.pause(letterbox.pace().grace, Priority::DEFAULT_DELAY)
        .await
}
