use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{
    arriving::Surveyor,
    estate::{Deed, Kinship, Lot, Tenancy},
    moving_in::{Mover, Moving, Premises, Registrar, cancel, is_moved_by},
    moving_updates::{Horizon, Page, UpdateStore},
    shard_assignment::Holding,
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

impl From<u32> for Phase {
    fn from(number: u32) -> Self {
        match number {
            0 => Self::Pending,
            1 => Self::Fetching,
            2 => Self::Ingesting,
            3 => Self::ApplyingUpdates,
            4 => Self::Settling,
            5 => Self::Complete,
            6 => Self::Cancelled,
            _ => Self::Failed,
        }
    }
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

pub type Held<T> =
    Lot<<T as Transfer>::Arrival, Mover<<T as Transfer>::Checkpoint, <T as Transfer>::Store>>;
type Contents<T> = <<T as Transfer>::Store as UpdateStore>::Contents;

pub trait Transfer: Sized {
    type Host: Host;
    type Arrival;
    type Checkpoint;
    type Store: UpdateStore + 'static;
    type Surveyor: Surveyor + Registrar<Checkpoint = Self::Checkpoint, Store = Self::Store>;

    fn host(&self) -> &Self::Host;
    fn moving(&self) -> &Moving<Self::Checkpoint, Self::Store>;
    fn premises(&self) -> &Premises<Self::Host, Self::Arrival, Self::Checkpoint, Self::Store>;
    fn surveyor(&self) -> &Self::Surveyor;
    fn persist(&self);
    fn made_durable(&self, version: Version) -> Operation<()>;
    fn open_log(&self) -> Version;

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
    fn report_falling_back(&self, version: Version);
    fn fetch_instead(&self, range: &KeyRange, version: Version) -> Result<(), Fault>;
    fn report_changed(&self, held: &Held<Self>);
    fn report_checkpoints(&self, elapsed: f64);
    fn take_checkpoints(&self) -> Vec<Self::Checkpoint>;
    fn report_fetched(&self);

    fn report_ingestion(&self);
    fn restore(&self) -> Operation<()>;
    fn report_ingest_failure(&self, fault: &Fault);
    fn report_restored(&self);
    fn adopt_data(&self) -> Result<(), Fault>;
    fn report_ingested(&self, elapsed: f64);

    fn report_updating(&self);
    fn turn_in_update(&self) -> Operation<()>;
    fn open_version(&self) -> Result<Version, Fault>;
    fn horizon(&self) -> Horizon;
    fn batch_limit(&self) -> usize;
    fn report_batch(&self, version: Version, batch: &[Page<Contents<Self>>]);
    fn inject(&self, version: Version, update: Page<Contents<Self>>);
    fn log_readable(&self, range: &KeyRange, deed: Deed) -> Result<(), Fault>;
    fn report_progress(&self);
    fn reached(&self, version: Version) -> Operation<()>;
    fn report_updated(&self, elapsed: f64);
    fn report_replaced(&self, held: &Held<Self>);
    fn finish_opening(&self) -> Result<(), Fault>;
    fn report_update_failure(&self, fault: &Fault);
}

fn held<T: Transfer>(transfer: &T, range: &KeyRange) -> Result<Held<T>, Fault> {
    let lot = transfer.premises().at(range.begin());
    lot.ok_or_else(|| Fault::violated("every key belongs to a shard"))
}

fn whole<T: Transfer>(held: &Held<T>, range: &KeyRange) -> Result<Deed, Fault> {
    match held.shard.range == *range {
        true => Ok(held.shard.deed),
        false => Err(Fault::violated("a moved shard keeps its keys")),
    }
}

fn ranges<T: Transfer>(transfer: &T) -> Vec<KeyRange> {
    transfer.moving().record().ranges.clone()
}

fn fall_back<T: Transfer>(transfer: &T) -> Result<Version, Fault> {
    let version = transfer.open_log();
    transfer.report_falling_back(version);
    cancel(transfer.surveyor(), transfer.moving());
    for range in ranges(transfer) {
        let held = held(transfer, &range)?;
        match is_moved_by(&held, transfer.moving()) {
            true => {
                whole::<T>(&held, &range)?;
                drop(held);
                transfer.fetch_instead(&range, Version(version.0 - 1))?;
            }
            false => transfer.report_changed(&held),
        }
    }
    Ok(version)
}

fn inject<T: Transfer>(transfer: &T, version: Version) -> Result<Updates, Fault> {
    let moving = transfer.moving();
    let backlog = moving.backlog();
    let batch = backlog.deliver(transfer.batch_limit(), transfer.horizon())?;
    if !batch.is_empty() {
        transfer.report_batch(version, &batch);
    }
    for update in batch {
        let newest = update.version;
        match newest <= version && newest > moving.record().watermark {
            true => transfer.inject(version, update),
            false => Err(Fault::violated("moved updates are injected in order"))?,
        }
        moving.advance(newest);
    }
    transfer.open_log();
    let has_next = backlog.updates().borrow().has_next();
    Ok(match has_next {
        true => Updates::More,
        false => Updates::None,
    })
}

fn persist_readiness<T: Transfer>(transfer: &T) -> Result<Version, Fault> {
    let version = transfer.open_log();
    let moving = transfer.moving();
    moving.enter(Phase::Settling);
    transfer.surveyor().log_record(moving, Phase::Complete);
    let mut ranges = ranges(transfer);
    ranges.sort_by(|one, other| (one.begin(), one.end()).cmp(&(other.begin(), other.end())));
    for range in ranges {
        let held = held(transfer, &range)?;
        match is_moved_by(&held, moving) {
            true => transfer.log_readable(&range, whole::<T>(&held, &range)?),
            false => Err(Fault::violated("a moved shard waits to be read")),
        }?;
    }
    Ok(version)
}

fn make_readable<T: Transfer>(transfer: &T) -> Result<(), Fault> {
    let surveyor = transfer.surveyor();
    let layout = surveyor.layout();
    for range in ranges(transfer) {
        let held = held(transfer, &range)?;
        match is_moved_by(&held, transfer.moving()) {
            true => Ok(()),
            false => {
                transfer.report_replaced(&held);
                Err(Fault::CANCELLED)
            }
        }?;
        let deed = whole::<T>(&held, &range)?;
        drop(held);
        surveyor.announce(&range, Holding::Readable, deed);
        let premises = transfer.premises();
        premises.place(layout, range.clone(), Tenancy::Readable, deed)?;
        surveyor.offer(&range);
        premises.merge(layout, Kinship::Deed, &range)?;
    }
    transfer.finish_opening()?;
    transfer.moving().open();
    Ok(())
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
    (transfer.moving().phase() == phase)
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
        self.transfer.moving().phase().standing()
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
        let version = fall_back(&self.transfer)?;
        self.transfer.made_durable(Version(version.0 + 1)).await
    }

    async fn after_failure(&mut self, fault: Fault, attempt: u32) -> Result<Standing, Fault> {
        self.transfer.report_fetch_failure(&fault, attempt);
        let is_hopeless = attempt > MOST_ATTEMPTS || fault.code == ErrorCode::CHECKPOINT_NOT_FOUND;
        match (self.transfer.moving().phase(), is_hopeless) {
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
            let transfer = &self.transfer;
            transfer.report_checkpoints(transfer.host().now() - since);
            transfer.moving().adopt(transfer.take_checkpoints());
            transfer.moving().enter(Phase::Ingesting);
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
                        self.transfer.moving().enter(Phase::Fetching);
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
                let transfer = &self.transfer;
                transfer.moving().enter(Phase::ApplyingUpdates);
                transfer.persist();
                transfer.moving().finish_copying();
                transfer.report_ingested(transfer.host().now() - since);
                Ok(())
            }
        }
    }

    async fn apply_batch(&mut self) -> Result<Progress, Fault> {
        let transfer = &self.transfer;
        transfer.turn_in_update().await?;
        match transfer.moving().phase().standing() {
            Standing::Abandoned => Ok(Progress::Abandoned),
            Standing::Wanted => {
                let version = transfer.open_version()?;
                match inject(transfer, version)? {
                    Updates::None => {
                        let version = persist_readiness(transfer)?;
                        transfer.made_durable(Version(version.0 + 1)).await?;
                        Ok(match transfer.moving().phase().standing() {
                            Standing::Abandoned => Progress::Abandoned,
                            Standing::Wanted => Progress::Fetched,
                        })
                    }
                    Updates::More => {
                        let moving = transfer.moving();
                        transfer.surveyor().log_record(moving, moving.phase());
                        transfer.report_progress();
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
                self.transfer.moving().enter(Phase::Complete);
                self.transfer
                    .report_updated(self.transfer.host().now() - since);
                make_readable(&self.transfer)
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
        let phase = self.transfer.moving().phase();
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
    (transfer.moving().phase() != Phase::Pending)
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
