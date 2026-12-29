use std::cell::Cell;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Step {
    Locate,
    Ask,
    FallBack,
    Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Recourse {
    Fail,
    FallBack,
    Retry,
}

impl From<ErrorCode> for Recourse {
    fn from(code: ErrorCode) -> Self {
        match code {
            ErrorCode::WRONG_SHARD_SERVER | ErrorCode::ALL_ALTERNATIVES_FAILED => Self::Retry,
            _ => Self::Fail,
        }
    }
}

pub trait Reading: Host {
    fn start(&self) -> Operation<()>;
    fn open(&self) -> Result<Step, Fault>;
    fn locate(&self) -> Operation<()>;
    fn prepare(&self) -> Result<(), Fault>;
    fn stumble(&self) -> Option<Fault>;
    fn replaced(&self) -> Operation<()>;
    fn ask(&self) -> Operation<()>;
    fn count_answer(&self);
    fn accept(&self) -> Result<Step, Fault>;
    fn fall_back(&self) -> Operation<()>;
    fn mourn(&self, fault: Fault);
    fn recourse(&self, fault: Fault) -> Recourse;
    fn log_failure(&self, fault: Fault);
    fn forget(&self);
    fn abandon(&self);
}

async fn fetch(read: &impl Reading) -> Result<(), Fault> {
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

async fn finish(read: &impl Reading) -> Result<Step, Fault> {
    read.fall_back().await?;
    Ok(Step::Done)
}

async fn attempt(read: &impl Reading) -> Result<Step, Fault> {
    witnessed(|_| read.count_answer(), fetch(read)).await?;
    read.count_answer();
    match read.accept()? {
        Step::FallBack => finish(read).await,
        step => Ok(step),
    }
}

async fn ask(read: &impl Reading, rest: Rest) -> Result<Step, Fault> {
    read.prepare()?;
    let recourse = Cell::new(Recourse::Fail);
    let lament = |fault| {
        read.mourn(fault);
        recourse.set(read.recourse(fault));
        if recourse.get() == Recourse::Fail {
            read.log_failure(fault);
        }
    };
    let outcome = witnessed(lament, attempt(read)).await;
    match (outcome, recourse.get()) {
        (Ok(step), _) => Ok(step),
        (Err(fault), Recourse::Fail) => Err(fault),
        (Err(_), Recourse::FallBack) => {
            read.forget();
            Ok(Step::FallBack)
        }
        (Err(_), Recourse::Retry) => {
            read.forget();
            read.pause(rest.seconds, rest.priority).await?;
            Ok(Step::Locate)
        }
    }
}

async fn run(read: &impl Reading, rest: Rest) -> Result<(), Fault> {
    awaited(read.start()).await?;
    let mut step = read.open()?;
    while step != Step::Done {
        step = match step {
            Step::Locate => {
                awaited(read.locate()).await?;
                Step::Ask
            }
            Step::Ask => ask(read, rest).await?,
            Step::FallBack | Step::Done => finish(read).await?,
        };
    }
    Ok(())
}

pub async fn read(read: impl Reading, rest: Rest) -> Result<(), Fault> {
    witnessed(|_| read.abandon(), run(&read, rest)).await
}
