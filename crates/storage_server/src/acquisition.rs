use std::{convert::Infallible, mem::replace, rc::Rc};

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{arriving::Arriving, delivery};

pub(crate) const PATIENCE: u32 = 100;
const RAREST_REPORT: u32 = 1024;

#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Fetching,
    FetchingFeeds,
    Waiting,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Settling,
    Queued,
    Stored,
    Applied,
    Over,
}

impl From<Phase> for delivery::Phase {
    fn from(phase: Phase) -> Self {
        match phase {
            Phase::Fetching => Self::Fetching,
            Phase::FetchingFeeds => Self::FetchingFeeds,
            Phase::Waiting => Self::Waiting,
        }
    }
}

impl From<Phase> for Stage {
    fn from(phase: Phase) -> Self {
        match phase {
            Phase::Fetching => Self::Stored,
            Phase::FetchingFeeds | Phase::Waiting => Self::Applied,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Server {
    Running,
    ShuttingDown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Servers,
    Backup,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Budget {
    Left,
    Used,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reach {
    Nothing,
    Part,
    Everything,
}

#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mishap {
    StaleVersion,
    LostVersion,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Attempt {
    Failed,
    Finished,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Report {
    Silent,
    Due,
}

#[derive(Debug)]
pub(crate) struct Troubles {
    latest: Option<ErrorCode>,
    pub(crate) count: u32,
    next_report: u32,
}

impl Default for Troubles {
    fn default() -> Self {
        Self {
            latest: None,
            count: 0,
            next_report: 1,
        }
    }
}

impl Troubles {
    pub(crate) fn add(&mut self) -> Report {
        self.count += 1;
        match self.count == self.next_report {
            true => {
                self.next_report += self.next_report.min(RAREST_REPORT);
                Report::Due
            }
            false => Report::Silent,
        }
    }
}

pub trait Shard: 'static {
    type Host: Host;
    type Contents;

    fn host(&self) -> &Self::Host;
    fn server(&self) -> Server;
    fn version(&self) -> Version;
    fn durable(&self) -> Version;
    fn reached(&self, version: Version) -> Operation<()>;
    fn made_durable(&self, version: Version) -> Operation<()>;
    fn landing(&self) -> Result<Rc<Arriving<Self::Contents>>, Fault>;

    fn server_started(&self) -> Operation<()>;
    fn forget_feed_removals(&self);
    fn announce(&self);
    fn last_available(&self) -> Option<Version>;
    fn take_slot(&self) -> Operation<()>;
    fn hold_slot(&self);
    fn release_slot(&self);
    fn source(&self) -> Operation<Source>;
    fn feeds_listed(&self) -> Operation<()>;
    fn lock(&self) -> Operation<()>;
    fn unlock(&self);
    fn forget_locations(&self);

    fn open_read(&self);

    fn suffers(&self, mishap: Mishap) -> bool;
    fn newest_committed(&self) -> Operation<Version>;
    fn report_lost_version(&self, fault: &Fault);
    fn read_at(&self, version: Version);
    fn restored_source(&self) -> Operation<Source>;
    fn restored_version(&self, version: Version) -> Operation<Version>;
    fn read_servers(&self);
    fn read_backup(&self, version: Version);
    fn expect_blocks(&self);
    fn budget(&self) -> Budget;
    fn budget_changed(&self) -> Operation<()>;
    fn next_block(&self) -> Operation<()>;
    fn store_block(&self, version: Version) -> Operation<()>;
    fn sample_block(&self);
    fn reach(&self) -> Reach;
    fn report_failed_block(&self, fault: &Fault);
    fn ignore_locality(&self);
    fn report_attempts(&self, attempts: u32, version: Version);
    fn retry_delay(&self) -> f64;
    fn split(&self) -> Result<(), Fault>;

    fn trust_locality(&self);
    fn report_copied(&self);
    fn fetch_feeds(&self, until: Version);
    fn expect_data(&self, version: Version);
    fn data_arrived(&self) -> Operation<()>;
    fn feeds_fetched(&self) -> Operation<()>;
    fn turn_in_update(&self) -> Operation<()>;
    fn transfer(&self, version: Version);
    fn fetch_new_feeds(&self, after: Version, until: Version);
    fn inject(&self, version: Version, updates: Vec<Self::Contents>);
    fn new_feeds_fetched(&self) -> Operation<()>;
    fn make_available(&self, version: Version);
    fn publish(&self) -> Result<(), Fault>;
    fn report_success(&self);

    fn report_end(&self, fault: &Fault);
    fn discard_stored(&self);
    fn discard_applied(&self);
    fn fail(&self, fault: &Fault);
}

pub async fn acquire(shard: impl Shard) -> Result<(), Fault> {
    let mut acquisition = Acquisition {
        shard,
        stage: Stage::Settling,
    };
    let outcome = acquisition.run().await;
    if let Err(fault) = &outcome {
        acquisition.abandon(fault);
    }
    outcome
}

fn is_transient(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::END_OF_STREAM
            | ErrorCode::CONNECTION_FAILED
            | ErrorCode::TRANSACTION_TOO_OLD
            | ErrorCode::FUTURE_VERSION
            | ErrorCode::PROCESS_BEHIND
            | ErrorCode::SERVER_OVERLOADED
            | ErrorCode::BLOB_GRANULE_REQUEST_FAILED
            | ErrorCode::BLOB_GRANULE_TRANSACTION_TOO_OLD
            | ErrorCode::GRV_PROXY_MEMORY_LIMIT_EXCEEDED
            | ErrorCode::COMMIT_PROXY_MEMORY_LIMIT_EXCEEDED
    )
}

struct Acquisition<S: Shard> {
    shard: S,
    stage: Stage,
}

impl<S: Shard> Acquisition<S> {
    async fn run(&mut self) -> Result<(), Fault> {
        self.settle().await?;
        self.queue().await?;
        let version = self.copy().await?;
        self.wait_for_data(version).await?;
        self.transfer(version).await?;
        self.publish().await
    }

    fn enter(&mut self, phase: Phase) -> Result<(), Fault> {
        self.shard.landing()?.enter(phase.into());
        self.stage = phase.into();
        Ok(())
    }

    async fn yield_turn(&self) -> Result<(), Fault> {
        self.shard.host().pause(0.0, Priority::DEFAULT_DELAY).await
    }

    async fn settle(&mut self) -> Result<(), Fault> {
        let shard = &self.shard;
        shard.server_started().await?;
        if shard.version() == shard.durable() {
            shard.reached(shard.version().next()).await?;
            self.yield_turn().await?;
        }
        self.stage = Stage::Queued;
        Ok(())
    }

    async fn queue(&mut self) -> Result<(), Fault> {
        let shard = &self.shard;
        shard.announce();
        let blocking = shard
            .last_available()
            .filter(|&version| version >= shard.durable());
        if let Some(version) = blocking {
            shard.made_durable(version.next()).await?;
        }
        shard.take_slot().await?;
        shard.hold_slot();
        Ok(())
    }

    async fn copy(&mut self) -> Result<Version, Fault> {
        let source = self.shard.source().await?;
        if let Source::Servers = source {
            self.shard.feeds_listed().await?;
        }
        self.shard.lock().await?;
        self.enter(Phase::Fetching)?;
        self.shard.unlock();
        self.yield_turn().await?;
        self.shard.forget_locations();

        let mut troubles = Troubles::default();
        let mut version = self.choose_version(&mut troubles).await?;
        while let Attempt::Failed = self.attempt(source, version, &mut troubles).await? {
            version = self.choose_version(&mut troubles).await?;
        }
        Ok(version)
    }

    async fn choose_version(&self, troubles: &mut Troubles) -> Result<Version, Fault> {
        let shard = &self.shard;
        shard.open_read();
        let local = shard.landing()?.fetched().max(shard.version());
        if shard.suffers(Mishap::StaleVersion) {
            troubles.latest = Some(ErrorCode::TRANSACTION_TOO_OLD);
        }
        let version = match troubles.latest {
            Some(ErrorCode::TRANSACTION_TOO_OLD) => {
                self.newest_committed(troubles).await?.max(local)
            }
            _ => local,
        };
        shard.landing()?.fetch_at(version)?;
        shard.read_at(version);
        Ok(version)
    }

    async fn newest_committed(&self, troubles: &mut Troubles) -> Result<Version, Fault> {
        let shard = &self.shard;
        let newest = shard.newest_committed().await.and_then(|version| {
            match shard.suffers(Mishap::LostVersion) {
                true => Err(Fault::genuine(ErrorCode::GRV_PROXY_MEMORY_LIMIT_EXCEEDED)),
                false => Ok(version),
            }
        });
        match newest {
            Err(fault) if fault.code != ErrorCode::OPERATION_CANCELLED => {
                shard.report_lost_version(&fault);
                troubles.latest = Some(fault.code);
                Ok(shard.landing()?.fetched())
            }
            settled => settled,
        }
    }

    async fn attempt(
        &self,
        source: Source,
        version: Version,
        troubles: &mut Troubles,
    ) -> Result<Attempt, Fault> {
        let shard = &self.shard;
        self.open_source(source, version).await?;
        shard.expect_blocks();
        let Err(fault) = self.copy_blocks(version).await;
        let fault = Err(fault).or_else(|fault: Fault| match is_transient(fault.code) {
            true => Ok(fault),
            false => Err(fault),
        })?;
        troubles.latest = Some(fault.code);
        match shard.reach() {
            Reach::Nothing => {
                self.back_off(&fault, version, troubles).await?;
                Ok(Attempt::Failed)
            }
            Reach::Part => {
                shard.split()?;
                Ok(Attempt::Finished)
            }
            Reach::Everything => Ok(Attempt::Finished),
        }
    }

    async fn open_source(&self, source: Source, version: Version) -> Result<(), Fault> {
        let shard = &self.shard;
        let source = match source {
            Source::Servers => Source::Servers,
            Source::Backup => shard.restored_source().await?,
        };
        match source {
            Source::Servers => shard.read_servers(),
            Source::Backup => shard.read_backup(shard.restored_version(version).await?),
        }
        Ok(())
    }

    async fn copy_blocks(&self, version: Version) -> Result<Infallible, Fault> {
        let shard = &self.shard;
        loop {
            while let Budget::Used = shard.budget() {
                shard.budget_changed().await?;
            }
            shard.next_block().await?;
            shard.store_block(version).await?;
            shard.sample_block();
        }
    }

    async fn back_off(
        &self,
        fault: &Fault,
        version: Version,
        troubles: &mut Troubles,
    ) -> Result<(), Fault> {
        let shard = &self.shard;
        shard.report_failed_block(fault);
        if troubles.count >= PATIENCE {
            shard.ignore_locality();
        }
        if let Report::Due = troubles.add() {
            shard.report_attempts(troubles.count, version);
        }
        shard
            .host()
            .pause_about(shard.retry_delay(), Priority::DEFAULT_DELAY)
            .await
    }

    async fn wait_for_data(&self, version: Version) -> Result<(), Fault> {
        let shard = &self.shard;
        shard.trust_locality();
        shard.landing()?.finish_copying();
        shard.report_copied();
        shard.fetch_feeds(version.next());
        shard.expect_data(version);
        shard.release_slot();
        shard.data_arrived().await?;
        shard.feeds_fetched().await
    }

    async fn transfer(&mut self, version: Version) -> Result<(), Fault> {
        self.shard.turn_in_update().await?;
        self.enter(Phase::FetchingFeeds)?;
        let shard = &self.shard;
        let transferred = shard.version().next();
        shard.transfer(transferred);
        shard.fetch_new_feeds(version.next(), transferred);
        self.inject(transferred)?;
        shard.new_feeds_fetched().await?;
        shard.forget_feed_removals();
        Ok(())
    }

    fn inject(&self, version: Version) -> Result<(), Fault> {
        let landing = self.shard.landing()?;
        let withheld = landing.take_withheld();
        match withheld.first() {
            Some(first) if first.version <= landing.fetched() => {
                Err(Fault::violated("only updates after the fetch are withheld"))
            }
            Some(_) | None => Ok(()),
        }?;
        let updates = withheld.into_iter().map(|update| update.contents);
        self.shard.inject(version, updates.collect());
        Ok(())
    }

    async fn publish(&mut self) -> Result<(), Fault> {
        self.enter(Phase::Waiting)?;
        let available = self.shard.version().next();
        self.shard.make_available(available);
        self.shard.made_durable(available).await?;
        self.stage = Stage::Over;
        self.shard.publish()?;
        self.shard.report_success();
        Ok(())
    }

    fn abandon(&mut self, fault: &Fault) {
        match replace(&mut self.stage, Stage::Over) {
            Stage::Over => {}
            Stage::Settling => self.forget_feed_removals(),
            stage => {
                self.shard.report_end(fault);
                self.forget_feed_removals();
                self.clean_up(stage, fault.code);
                self.shard.fail(fault);
            }
        }
    }

    fn forget_feed_removals(&self) {
        match self.shard.server() {
            Server::Running => self.shard.forget_feed_removals(),
            Server::ShuttingDown => {}
        }
    }

    fn clean_up(&self, stage: Stage, code: ErrorCode) {
        match (code, self.shard.server(), stage) {
            (ErrorCode::OPERATION_CANCELLED, Server::Running, Stage::Stored) => {
                self.shard.discard_stored();
            }
            (ErrorCode::OPERATION_CANCELLED, Server::Running, Stage::Applied) => {
                self.shard.discard_applied();
            }
            _ => {}
        }
    }
}

impl<S: Shard> Drop for Acquisition<S> {
    fn drop(&mut self) {
        self.abandon(&Fault::CANCELLED);
    }
}
