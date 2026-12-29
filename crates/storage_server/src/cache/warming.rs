use std::{mem::replace, rc::Rc};

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{
    acquisition::{PATIENCE, Report, Troubles},
    arriving::{Arriving, Grounds, Surveyor, publish},
    delivery::Phase,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reply {
    Last,
    ReadThrough,
    Partial,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Contents {
    Whole,
    Cut,
}

pub trait Warming: 'static {
    type Host: Host;
    type Contents;
    type Moved;
    type Surveyor: Surveyor<Contents = Self::Contents>;

    fn host(&self) -> &Self::Host;
    fn landing(&self) -> Result<Rc<Arriving<Self::Contents>>, Fault>;
    fn grounds(&self) -> &Grounds<Self::Host, Self::Contents, Self::Moved>;
    fn surveyor(&self) -> &Self::Surveyor;
    fn started(&self) -> Operation<()>;
    fn check(&self) -> Result<(), Fault>;
    fn last_available(&self) -> Result<Version, Fault>;
    fn oldest(&self) -> Version;
    fn version(&self) -> Version;
    fn forgotten(&self, version: Version) -> Operation<()>;
    fn report_settled(&self);
    fn take_slot(&self) -> Operation<()>;
    fn hold_slot(&self);
    fn release_slot(&self);
    fn lock(&self) -> Operation<()>;
    fn unlock(&self);
    fn report_unblocked(&self, version: Version);

    fn open_read(&self, version: Version) -> Result<(), Fault>;
    fn read(&self) -> Operation<()>;
    fn reply(&self) -> Reply;
    fn keep_last(&self);
    fn keep_part(&self) -> Result<(), Fault>;
    fn read_from_mark(&self);
    fn read_past_last(&self);
    fn has_progressed(&self) -> bool;
    fn cut_short(&self);
    fn contents(&self) -> Contents;

    fn count_block(&self, version: Version);
    fn rows(&self) -> usize;
    fn store(&self, index: usize, version: Version) -> Result<(), Fault>;
    fn report_overflow(&self);
    fn lingering(&self) -> Option<Operation<()>>;
    fn report_failed_block(&self, fault: &Fault);
    fn ignore_locality(&self);
    fn report_attempts(&self, count: u32, last: Version, next: Version);
    fn retry_delay(&self) -> f64;

    fn turn_in_update(&self) -> Operation<()>;
    fn transfer(&self, version: Version) -> Result<(), Fault>;
    fn discard_fetched(&self);
    fn discard_applied(&self);
    fn fail(&self, fault: &Fault);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Settling,
    Queued,
    Fetching,
    Reading,
    Waiting,
    Over,
}

struct Warmup<W: Warming> {
    range: W,
    stage: Stage,
}

pub async fn warm(range: impl Warming) -> Result<(), Fault> {
    let mut warmup = Warmup {
        range,
        stage: Stage::Settling,
    };
    warmup.run().await.inspect_err(|fault| {
        warmup.stage = Stage::Over;
        warmup.range.fail(fault);
    })
}

impl<W: Warming> Warmup<W> {
    async fn run(&mut self) -> Result<(), Fault> {
        self.settle().await?;
        self.queue().await?;
        self.load().await?;
        self.publish().await
    }

    async fn turn(&self) -> Result<(), Fault> {
        self.range.host().pause(0.0, Priority::DEFAULT_DELAY).await
    }

    async fn settle(&mut self) -> Result<(), Fault> {
        self.range.started().await?;
        self.stage = Stage::Queued;
        Ok(())
    }

    async fn queue(&mut self) -> Result<(), Fault> {
        let range = &self.range;
        range.check()?;
        let available = range.last_available()?;
        if available != Version::NONE && available >= range.oldest() {
            range.forgotten(available.next()).await?;
        }
        range.report_settled();
        range.take_slot().await?;
        range.hold_slot();
        range.lock().await?;
        range.landing()?.enter(Phase::Fetching);
        self.stage = Stage::Fetching;
        Ok(())
    }

    async fn load(&mut self) -> Result<(), Fault> {
        let mut version = self.range.version();
        self.range.unlock();
        self.turn().await?;
        self.range.report_unblocked(version);
        let mut troubles = Troubles::default();
        while let Err(fault) = self.read_block(version).await {
            version = self.recover(fault, version, &mut troubles)?;
            let range = &self.range;
            range
                .host()
                .pause_about(range.retry_delay(), Priority::DEFAULT_DELAY)
                .await?;
        }
        self.range.landing()?.finish_copying();
        self.range.release_slot();
        Ok(())
    }

    fn recover(
        &self,
        fault: Fault,
        version: Version,
        troubles: &mut Troubles,
    ) -> Result<Version, Fault> {
        let range = &self.range;
        match fault.code {
            ErrorCode::TRANSACTION_TOO_OLD => {
                let next = range.version();
                range.landing()?.fetch_at(next)?;
                if troubles.count >= PATIENCE {
                    range.ignore_locality();
                }
                if let Report::Due = troubles.add() {
                    range.report_attempts(troubles.count, version, next);
                }
                Ok(next)
            }
            ErrorCode::FUTURE_VERSION | ErrorCode::PROCESS_BEHIND => Ok(version),
            _ => Err(fault),
        }
    }

    async fn read_block(&mut self, version: Version) -> Result<(), Fault> {
        self.stage = Stage::Reading;
        let outcome = store_block(&self.range, version).await;
        self.stage = Stage::Fetching;
        outcome.inspect_err(|fault| self.range.report_failed_block(fault))
    }

    async fn publish(&mut self) -> Result<(), Fault> {
        let range = &self.range;
        range.turn_in_update().await?;
        range.landing()?.enter(Phase::Waiting);
        self.stage = Stage::Waiting;
        let transferred = range.version().next();
        range.transfer(transferred)?;
        range.forgotten(transferred).await?;
        self.stage = Stage::Over;
        let range = &self.range;
        publish(range.grounds(), range.surveyor(), range.landing()?)?;
        range.check()
    }
}

impl<W: Warming> Drop for Warmup<W> {
    fn drop(&mut self) {
        let range = &self.range;
        match replace(&mut self.stage, Stage::Over) {
            Stage::Over | Stage::Settling => {}
            Stage::Queued => range.fail(&Fault::CANCELLED),
            Stage::Reading => {
                range.report_failed_block(&Fault::CANCELLED);
                range.discard_fetched();
                range.fail(&Fault::CANCELLED);
            }
            Stage::Fetching => {
                range.discard_fetched();
                range.fail(&Fault::CANCELLED);
            }
            Stage::Waiting => {
                range.discard_applied();
                range.fail(&Fault::CANCELLED);
            }
        }
    }
}

async fn store_block(range: &impl Warming, version: Version) -> Result<(), Fault> {
    range.open_read(version)?;
    read_range(range).await?;
    range.count_block(version);
    for index in 0..range.rows() {
        range.store(index, version)?;
        if let Some(turn) = range.host().give_way(Priority::DEFAULT_YIELD) {
            turn.await?;
        }
    }
    match range.contents() {
        Contents::Whole => {
            if let Some(lingering) = range.lingering() {
                lingering.await?;
            }
            Ok(())
        }
        Contents::Cut => {
            range.report_overflow();
            Err(Fault::genuine(ErrorCode::PLEASE_REBOOT))
        }
    }
}

async fn read_range(range: &impl Warming) -> Result<(), Fault> {
    match read_replies(range).await {
        Err(fault)
            if range.has_progressed()
                && matches!(
                    fault.code,
                    ErrorCode::TRANSACTION_TOO_OLD
                        | ErrorCode::FUTURE_VERSION
                        | ErrorCode::PROCESS_BEHIND
                ) =>
        {
            range.cut_short();
            Ok(())
        }
        outcome => outcome,
    }
}

async fn read_replies(range: &impl Warming) -> Result<(), Fault> {
    let mut reply = next_reply(range).await?;
    while reply != Reply::Last {
        range.keep_part()?;
        match reply {
            Reply::Partial => range.read_past_last(),
            Reply::ReadThrough | Reply::Last => range.read_from_mark(),
        }
        reply = next_reply(range).await?;
    }
    range.keep_last();
    Ok(())
}

async fn next_reply(range: &impl Warming) -> Result<Reply, Fault> {
    range.read().await?;
    Ok(range.reply())
}
