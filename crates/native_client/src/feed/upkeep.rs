use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    tasks::{awaited, checkpoint},
};
use futures::future::{Either, select};

const BETWEEN_SWEEPS: f64 = 5.0;

pub trait Pace: Host {
    fn version(&self) -> Version;
    fn desired(&self) -> Version;
    fn reaches(&self, version: Version) -> Operation<()>;
    fn desires(&self, version: Version) -> Operation<()>;
    fn ask(&self, version: Version) -> Operation<i64>;
    fn advance(&self, version: Version);
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Patience {
    pub batch: f64,
    pub rest: f64,
}

async fn hurry(pace: &impl Pace, patience: Patience) -> Result<(), Fault> {
    match pace.ask(pace.desired()).await {
        Ok(version) => {
            if Version(version) > pace.version() {
                pace.advance(Version(version));
                checkpoint().await;
            }
            Ok(())
        }
        Err(fault) if fault.code == ErrorCode::SERVER_OVERLOADED => {
            if patience.rest > patience.batch {
                pace.pause(patience.rest - patience.batch, Priority::DEFAULT_DELAY)
                    .await?;
            }
            Ok(())
        }
        Err(fault) => Err(fault),
    }
}

async fn wait_for_batch(pace: &impl Pace, patience: Patience) -> Result<(), Fault> {
    let batch = pace.pause(patience.batch, Priority::DEFAULT_DELAY);
    let (Either::Left((outcome, _)) | Either::Right((outcome, _))) =
        select(batch, pace.reaches(pace.desired())).await;
    outcome
}

pub async fn keep_pace(pace: impl Pace, patience: Patience) -> Result<(), Fault> {
    loop {
        match pace.version() < pace.desired() {
            false => pace.desires(Version(pace.version().0 + 1)).await?,
            true => {
                wait_for_batch(&pace, patience).await?;
                if pace.version() < pace.desired() {
                    hurry(&pace, patience).await?;
                }
            }
        }
    }
}

pub trait Flush: Host {
    fn is_wanted(&self) -> bool;
    fn changed(&self) -> Operation<()>;
    fn begin(&self);
    fn commit(&self) -> Operation<()>;
}

pub async fn keep_flushing(flush: impl Flush) -> Result<(), Fault> {
    loop {
        while !flush.is_wanted() {
            flush.changed().await?;
        }
        flush.begin();
        awaited(flush.commit()).await?;
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Use {
    Active,
    Idle { since: f64 },
}

impl Use {
    fn is_over(self, now: f64, expiry: f64) -> bool {
        match self {
            Self::Active => false,
            Self::Idle { since } => now - since > expiry,
        }
    }
}

pub trait Shelf: Host {
    fn filled(&self) -> Operation<()>;
    fn uses(&self) -> Vec<Use>;
    fn discard(&self, position: usize);
}

pub async fn keep_tidy(shelf: impl Shelf, expiry: f64) -> Result<(), Fault> {
    shelf.filled().await?;
    shelf.pause(expiry, Priority::DEFAULT_DELAY).await?;
    loop {
        let now = shelf.now();
        let over = shelf
            .uses()
            .into_iter()
            .position(|usage| usage.is_over(now, expiry));
        if let Some(position) = over {
            shelf.discard(position);
        }
        shelf.pause(BETWEEN_SWEEPS, Priority::DEFAULT_DELAY).await?;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Remains {
    Nothing,
    More,
}

pub trait Filling: Host {
    fn read(&self) -> Operation<()>;
    fn shelve(&self) -> Result<Remains, Fault>;
}

pub async fn fill(filling: impl Filling) -> Result<(), Fault> {
    let mut remains = Remains::More;
    while remains == Remains::More {
        filling.read().await?;
        remains = filling.shelve()?;
    }
    Ok(())
}
