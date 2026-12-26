use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::awaited,
    witness::witnessed,
};
use futures::TryFutureExt;

use crate::race::first;

const TOO_OLD: Fault = Fault::genuine(ErrorCode::TRANSACTION_TOO_OLD);

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rest {
    pub seconds: f64,
    pub priority: Priority,
}

pub trait ValueRead: Host {
    fn start(&self) -> Operation<()>;
    fn open(&self) -> Result<(), Fault>;
    fn locate(&self) -> Operation<()>;
    fn prepare(&self);
    fn stumble(&self) -> Option<Fault>;
    fn replaced(&self) -> Operation<()>;
    fn ask(&self) -> Operation<()>;
    fn count_answer(&self);
    fn accept(&self);
    fn mourn(&self);
    fn log_failure(&self, fault: Fault);
    fn forget(&self);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Trouble {
    Moved,
    Fatal,
}

impl From<ErrorCode> for Trouble {
    fn from(code: ErrorCode) -> Self {
        match code {
            ErrorCode::WRONG_SHARD_SERVER | ErrorCode::ALL_ALTERNATIVES_FAILED => Self::Moved,
            _ => Self::Fatal,
        }
    }
}

async fn fetch(read: &impl ValueRead) -> Result<(), Fault> {
    match read.stumble() {
        Some(fault) => Err(fault),
        None => {
            first(
                read.replaced().and_then(async |()| Err(TOO_OLD)),
                read.ask(),
            )
            .await
        }
    }
}

fn give_up(read: &impl ValueRead, fault: Fault) {
    read.count_answer();
    read.mourn();
    if Trouble::from(fault.code) == Trouble::Fatal {
        read.log_failure(fault);
    }
}

async fn attempt(read: &impl ValueRead) -> Result<(), Fault> {
    read.prepare();
    witnessed(|fault| give_up(read, fault), fetch(read)).await?;
    read.count_answer();
    read.accept();
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Reading,
    Done,
}

pub async fn read_value(read: impl ValueRead, rest: Rest) -> Result<(), Fault> {
    awaited(read.start()).await?;
    read.open()?;
    let mut stage = Stage::Reading;
    while stage == Stage::Reading {
        awaited(read.locate()).await?;
        stage = match attempt(&read).await {
            Err(fault) if Trouble::from(fault.code) == Trouble::Moved => {
                read.forget();
                read.pause(rest.seconds, rest.priority).await?;
                Stage::Reading
            }
            outcome => outcome.map(|()| Stage::Done)?,
        };
    }
    Ok(())
}
