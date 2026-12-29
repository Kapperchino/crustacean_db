use std::ops::ControlFlow;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    calls::next_call,
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    priority::Priority,
};

use crate::shared::COMPONENT;

const SLOW_REMOVAL: Site = Site {
    component: COMPONENT,
    number: 2541,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Primacy {
    Primary,
    Remote,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listing {
    Listed,
    Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Uninitialized,
    Recovering,
    Recovered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Roll {
    pub primacy: Primacy,
    pub listing: Listing,
    pub phase: Phase,
    pub recruited: u64,
    pub published: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Current,
    Superseded,
    Displaced,
}

impl From<Roll> for Standing {
    fn from(roll: Roll) -> Self {
        let is_later = roll.published > roll.recruited;
        let is_same = roll.published == roll.recruited;
        let is_final = match (roll.primacy, roll.phase) {
            (_, Phase::Uninitialized) => false,
            (Primacy::Primary, _) => is_later || is_same,
            (Primacy::Remote, Phase::Recovering) => is_later,
            (Primacy::Remote, Phase::Recovered) => is_later || is_same,
        };
        match (roll.listing, is_final, is_later) {
            (Listing::Missing, true, _) => Self::Displaced,
            (_, _, true) => Self::Superseded,
            (_, _, false) => Self::Current,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Life {
    Running,
    Terminated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Introduction {
    Premature,
    Due,
    Made,
}

pub trait Rejoiner: 'static {
    type Host: Host;

    fn host(&self) -> &Self::Host;
    fn roll(&self) -> Roll;
    fn report_displaced(&self);
    fn longest_lag(&self) -> f64;
    fn stop(&self);
    fn life(&self) -> Life;
    fn introduction(&self) -> Introduction;
    fn report_rejoining(&self);
    fn introduce(&self) -> Operation<()>;
    fn news(&self) -> Operation<()>;
    fn permission_or_news(&self) -> Operation<()>;
}

pub async fn rejoin(log: impl Rejoiner) -> Result<(), Fault> {
    let mut rejoining = ControlFlow::Continue(());
    while let ControlFlow::Continue(()) = rejoining {
        match Standing::from(log.roll()) {
            Standing::Displaced => leave(&log).await?,
            Standing::Superseded => log.stop(),
            Standing::Current => {}
        }
        rejoining = match log.life() {
            Life::Terminated => ControlFlow::Break(()),
            Life::Running => {
                stay(&log).await?;
                ControlFlow::Continue(())
            }
        };
    }
    Ok(())
}

async fn leave(log: &impl Rejoiner) -> Result<(), Fault> {
    log.report_displaced();
    let host = log.host();
    if host.misbehaves(SLOW_REMOVAL, Odds::Usual) {
        let lag = log.longest_lag() * host.uniform();
        host.pause(lag, Priority::DEFAULT_DELAY).await?;
    }
    Err(Fault::genuine(ErrorCode::WORKER_REMOVED))
}

#[derive(Clone, Copy)]
enum Call {
    Reply,
    News,
}

async fn stay(log: &impl Rejoiner) -> Result<(), Fault> {
    match log.introduction() {
        Introduction::Premature => log.permission_or_news().await,
        Introduction::Made => log.news().await,
        Introduction::Due => {
            log.report_rejoining();
            let listen = |call| match call {
                Call::Reply => log.introduce(),
                Call::News => log.news(),
            };
            next_call(&[Call::Reply, Call::News], listen).await.1
        }
    }
}
