use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

const MOST_ATTEMPTS: u32 = 10;
const BETWEEN_PHASES: f64 = 1.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Phase {
    Pending,
    Fetching,
    Ingesting,
    ApplyingUpdates,
    Settling,
    Complete,
    Cancelled,
    Failed,
}

impl Phase {
    fn standing(self) -> Standing {
        match self {
            Self::Cancelled | Self::Failed => Standing::Abandoned,
            _ => Standing::Wanted,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Standing {
    Wanted,
    Abandoned,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Updates {
    More,
    None,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Occupancy {
    Held,
    Vacant,
}

pub trait Transfer {
    type Host: Host;
    fn host(&self) -> &Self::Host;
    fn phase(&self) -> Phase;
    fn enter(&self, phase: Phase);
    fn persist(&self);
    fn made_durable(&self, version: Version) -> Operation<()>;

    fn report_begin(&self);
    fn ready(&self) -> Operation<()>;
    fn take_slot(&self) -> Operation<()>;
    fn hold_slot(&self);
    fn report_phase(&self);
    fn report_failure(&self, fault: &Fault);
    fn clean_up(&self);
    fn finish(&self) -> Result<(), Fault>;

    fn report_search(&self);
    fn forget_locations(&self);
    fn find_checkpoints(&self) -> Operation<()>;
    fn fetch_checkpoints(&self) -> Operation<()>;
    fn report_fetch_failure(&self, fault: &Fault, attempt: u32);
    fn retry_delay(&self) -> f64;
    fn fall_back(&self) -> Result<Version, Fault>;
    fn adopt_checkpoints(&self, elapsed: f64);
    fn report_fetched(&self);

    fn report_ingestion(&self);
    fn restore(&self) -> Operation<()>;
    fn report_ingest_failure(&self, fault: &Fault);
    fn report_restored(&self);
    fn adopt_data(&self) -> Result<(), Fault>;
    fn announce_data(&self, elapsed: f64);

    fn report_updating(&self);
    fn turn_in_update(&self) -> Operation<()>;
    fn open_version(&self) -> Result<Version, Fault>;
    fn inject(&self, version: Version) -> Result<Updates, Fault>;
    fn persist_readiness(&self) -> Result<Version, Fault>;
    fn persist_progress(&self);
    fn reached(&self, version: Version) -> Operation<()>;
    fn report_updated(&self, elapsed: f64);
    fn make_readable(&self) -> Result<(), Fault>;
    fn report_update_failure(&self, fault: &Fault);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Watch {
    Nothing,
    Phase,
    Fetch(u32),
    Restore,
    Update,
}

struct Move<T: Transfer> {
    transfer: T,
    watch: Watch,
}

impl<T: Transfer> Drop for Move<T> {
    fn drop(&mut self) {
        self.report(&Fault::CANCELLED);
    }
}

fn expected(transfer: &impl Transfer, phase: Phase) -> Result<(), Fault> {
    (transfer.phase() == phase)
        .then_some(())
        .ok_or_else(|| Fault::violated("a shard move takes its steps in order"))
}

impl<T: Transfer> Move<T> {
    fn report(&mut self, fault: &Fault) {
        let transfer = &self.transfer;
        match self.watch {
            Watch::Nothing | Watch::Phase => {}
            Watch::Fetch(attempt) => transfer.report_fetch_failure(fault, attempt),
            Watch::Restore => transfer.report_ingest_failure(fault),
            Watch::Update => transfer.report_update_failure(fault),
        }
        if self.watch != Watch::Nothing {
            transfer.report_failure(fault);
        }
        self.watch = Watch::Nothing;
    }

    fn standing(&self) -> Standing {
        self.transfer.phase().standing()
    }

    async fn try_fetch(&mut self) -> Result<Standing, Fault> {
        self.transfer.find_checkpoints().await?;
        match self.standing() {
            Standing::Abandoned => Ok(Standing::Abandoned),
            Standing::Wanted => {
                self.transfer.fetch_checkpoints().await?;
                Ok(self.standing())
            }
        }
    }

    async fn fall_back(&mut self) -> Result<(), Fault> {
        let version = self.transfer.fall_back()?;
        self.transfer.made_durable(Version(version.0 + 1)).await
    }

    async fn after_failure(&mut self, fault: Fault, attempt: u32) -> Result<Standing, Fault> {
        self.transfer.report_fetch_failure(&fault, attempt);
        let is_hopeless = attempt > MOST_ATTEMPTS || fault.code == ErrorCode::CHECKPOINT_NOT_FOUND;
        match (self.transfer.phase(), is_hopeless) {
            (Phase::Fetching, true) => {
                self.fall_back().await?;
                Ok(Standing::Abandoned)
            }
            (Phase::Fetching, false) => {
                self.transfer
                    .host()
                    .pause(self.transfer.retry_delay(), Priority::FETCH_KEYS)
                    .await?;
                Ok(Standing::Wanted)
            }
            _ => Err(fault),
        }
    }

    async fn fetch(&mut self) -> Result<(), Fault> {
        self.transfer.report_search();
        expected(&self.transfer, Phase::Fetching)?;
        let since = self.transfer.host().now();
        let mut attempt = 0;
        let mut progress = Progress::Trying;
        while progress == Progress::Trying {
            self.transfer
                .host()
                .pause(0.0, Priority::FETCH_KEYS)
                .await?;
            progress = match self.standing() {
                Standing::Abandoned => Progress::Abandoned,
                Standing::Wanted => {
                    attempt += 1;
                    self.transfer.forget_locations();
                    self.watch = Watch::Fetch(attempt);
                    let tried = self.try_fetch().await;
                    self.watch = Watch::Phase;
                    match tried {
                        Ok(Standing::Wanted) => Progress::Fetched,
                        Ok(Standing::Abandoned) => Progress::Abandoned,
                        Err(fault) => match self.after_failure(fault, attempt).await? {
                            Standing::Wanted => Progress::Trying,
                            Standing::Abandoned => Progress::Abandoned,
                        },
                    }
                }
            };
        }
        if progress == Progress::Fetched {
            self.transfer
                .adopt_checkpoints(self.transfer.host().now() - since);
            self.transfer.enter(Phase::Ingesting);
            self.transfer.persist();
            self.transfer.report_fetched();
        }
        Ok(())
    }

    async fn restore(&mut self) -> Result<Standing, Fault> {
        self.watch = Watch::Restore;
        let restored = self.transfer.restore().await;
        self.watch = Watch::Phase;
        match restored {
            Ok(()) => {
                self.transfer.report_restored();
                Ok(self.standing())
            }
            Err(fault) => {
                self.transfer.report_ingest_failure(&fault);
                match (fault.code, self.standing()) {
                    (ErrorCode::FAILED_TO_RESTORE_CHECKPOINT, Standing::Wanted) => {
                        self.transfer.enter(Phase::Fetching);
                        self.transfer.persist();
                        Ok(Standing::Abandoned)
                    }
                    _ => Err(fault),
                }
            }
        }
    }

    async fn ingest(&mut self) -> Result<(), Fault> {
        self.transfer.report_ingestion();
        expected(&self.transfer, Phase::Ingesting)?;
        let since = self.transfer.host().now();
        match self.restore().await? {
            Standing::Abandoned => Ok(()),
            Standing::Wanted => {
                self.transfer.adopt_data()?;
                self.transfer.enter(Phase::ApplyingUpdates);
                self.transfer.persist();
                self.transfer
                    .announce_data(self.transfer.host().now() - since);
                Ok(())
            }
        }
    }

    async fn apply_batch(&mut self) -> Result<Progress, Fault> {
        let transfer = &self.transfer;
        transfer.turn_in_update().await?;
        match transfer.phase().standing() {
            Standing::Abandoned => Ok(Progress::Abandoned),
            Standing::Wanted => {
                let version = transfer.open_version()?;
                match transfer.inject(version)? {
                    Updates::None => {
                        let version = transfer.persist_readiness()?;
                        transfer.made_durable(Version(version.0 + 1)).await?;
                        Ok(match transfer.phase().standing() {
                            Standing::Abandoned => Progress::Abandoned,
                            Standing::Wanted => Progress::Fetched,
                        })
                    }
                    Updates::More => {
                        transfer.persist_progress();
                        transfer.reached(Version(version.0 + 1)).await?;
                        Ok(Progress::Trying)
                    }
                }
            }
        }
    }

    async fn apply_updates(&mut self) -> Result<(), Fault> {
        let since = self.transfer.host().now();
        let mut progress = match self.standing() {
            Standing::Wanted => Progress::Trying,
            Standing::Abandoned => Progress::Abandoned,
        };
        while progress == Progress::Trying {
            progress = self.apply_batch().await?;
        }
        match progress {
            Progress::Fetched => {
                self.transfer.enter(Phase::Complete);
                self.transfer
                    .report_updated(self.transfer.host().now() - since);
                self.transfer.make_readable()
            }
            Progress::Trying | Progress::Abandoned => Ok(()),
        }
    }

    async fn update(&mut self) -> Result<(), Fault> {
        self.transfer.report_updating();
        expected(&self.transfer, Phase::ApplyingUpdates)?;
        self.watch = Watch::Update;
        let updated = self.apply_updates().await;
        self.watch = Watch::Phase;
        updated.inspect_err(|fault| self.transfer.report_update_failure(fault))
    }

    async fn step(&mut self) -> Result<Progress, Fault> {
        let phase = self.transfer.phase();
        self.transfer.report_phase();
        self.watch = Watch::Phase;
        let progress = match phase {
            Phase::Fetching => self.fetch().await.map(|()| Progress::Trying),
            Phase::Ingesting => self.ingest().await.map(|()| Progress::Trying),
            Phase::ApplyingUpdates => self.update().await.map(|()| Progress::Trying),
            Phase::Complete | Phase::Cancelled | Phase::Failed => {
                self.transfer.clean_up();
                Ok(Progress::Fetched)
            }
            Phase::Pending | Phase::Settling => Ok(Progress::Trying),
        };
        self.watch = Watch::Nothing;
        progress.inspect_err(|fault| self.transfer.report_failure(fault))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Progress {
    Trying,
    Fetched,
    Abandoned,
}

pub async fn move_shard(transfer: impl Transfer) -> Result<(), Fault> {
    transfer.report_begin();
    (transfer.phase() != Phase::Pending)
        .then_some(())
        .ok_or_else(|| Fault::violated("a pending shard move is not started"))?;
    transfer.ready().await?;
    transfer.take_slot().await?;
    transfer.hold_slot();
    let mut moving = Move {
        transfer,
        watch: Watch::Nothing,
    };
    while moving.step().await? == Progress::Trying {
        moving
            .transfer
            .host()
            .pause(BETWEEN_PHASES, Priority::FETCH_KEYS)
            .await?;
    }
    moving.transfer.finish()
}

pub trait Remains {
    fn report(&self);
    fn made_durable(&self, version: Version) -> Operation<()>;
    fn version(&self) -> Version;
    fn clear_updates(&self) -> Version;
    fn occupancy(&self) -> Occupancy;
    fn clear_record(&self);
    fn forget(&self);
}

pub async fn clean_up(remains: impl Remains) -> Result<(), Fault> {
    remains.report();
    remains.made_durable(remains.version()).await?;
    let version = remains.clear_updates();
    let occupancy = remains.occupancy();
    if occupancy == Occupancy::Vacant {
        remains.clear_record();
    }
    remains.made_durable(Version(version.0 + 1)).await?;
    if occupancy == Occupancy::Vacant {
        remains.forget();
    }
    Ok(())
}
