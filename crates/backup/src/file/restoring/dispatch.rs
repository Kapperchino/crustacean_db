use crate::file::restoring::complete::order_restore_completion;
use crate::file::restoring::load_logs::begin_block_order;
use std::ffi::CStr;

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::{Host, Odds, Site},
    priority::Priority as Urgency,
};
use futures::future::try_join_all;

use crate::{
    actor::Actor,
    file::{
        depot::{Block, Completion, Depot, Errand, Shop, Trade},
        restoring::{
            load_logs::BlockOrder,
            records::{RestoreFile, RestoreRecords},
        },
        schema::{MISSING, Parameter},
    },
    task_bucket::{milestone::Milestone, task::Priority, workshop::TransactionOf},
    trace::unsigned,
};

pub const TRADE: Trade = Trade {
    name: "restore_dispatch",
    version: 1,
};
const BEGIN: Parameter<Version> = Parameter::named("beginVersion");
const FILE: Parameter<Bytes> = Parameter::named("beginFile");
const BLOCK: Parameter<i64> = Parameter::named("beginBlock");
const BATCH: Parameter<i64> = Parameter::named("batchSize");
const REMAINING: Parameter<i64> = Parameter::named("remainingInBatch");
const TOLERATED_SECONDS: i64 = 300;
const IMPATIENT: Site = Site {
    component: "FileBackupAgent",
    number: 10,
};
const ONE_FILE: Site = Site {
    component: "FileBackupAgent",
    number: 11,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Position {
    pub version: Version,
    pub file: Bytes,
    pub block: i64,
}

impl Position {
    pub fn start_of(version: Version) -> Self {
        Self {
            version,
            file: Bytes::new(),
            block: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Quota {
    pub batch: i64,
    pub remaining: i64,
}

pub struct DispatchOrder {
    pub position: Position,
    pub quota: Quota,
    pub completion: Completion,
    pub after: Option<Milestone>,
}

impl DispatchOrder {
    pub fn next(position: Position, quota: Quota) -> Self {
        Self {
            position,
            quota,
            completion: Completion::Signalling(Bytes::new()),
            after: None,
        }
    }
}

pub async fn order_restore_dispatch<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    records: &RestoreRecords,
    order: DispatchOrder,
) -> Result<Bytes, Fault> {
    let errand = Errand {
        priority: match order.quota.remaining > 0 {
            true => Priority(1),
            false => Priority::LOWEST,
        },
        after: order.after,
        settings: vec![
            BEGIN.to(&order.position.version),
            BATCH.to(&order.quota.batch),
            REMAINING.to(&order.quota.remaining),
            BLOCK.to(&order.position.block),
            FILE.to(&order.position.file),
        ],
        ..Errand::new(TRADE, &records.0, order.completion)
    };
    shop.send(transaction, errand).await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Batch {
    New,
    Continued,
}

impl From<i64> for Batch {
    fn from(remaining: i64) -> Self {
        match remaining > 0 {
            true => Self::Continued,
            false => Self::New,
        }
    }
}

struct Dispatch<'a, D: Depot> {
    shop: &'a Shop<D>,
    transaction: &'a TransactionOf<D>,
    task: &'a D::Task,
    records: RestoreRecords,
    done: Milestone,
    batch: Batch,
    goal: Version,
    begin: Position,
    quota: Quota,
    lag: i64,
}

pub async fn finish<D: Depot>(
    shop: Shop<D>,
    transaction: TransactionOf<D>,
    task: D::Task,
) -> Result<(), Fault> {
    let records = RestoreRecords::of_task(&task)?;
    let version = BEGIN.demand(&task)?;
    let done = shop.done(&task);
    let remaining = REMAINING.demand(&task)?;
    let batch = Batch::from(remaining);
    let database = shop.depot.database_of(&transaction);
    let (_, goal, ()) = futures::try_join!(
        records.applies_only_logs().get(&transaction),
        records.version().demand(&transaction),
        shop.check_version(&database, &task, TRADE),
    )?;
    if batch == Batch::New && version > Version(0) {
        records.apply_until(&transaction, version.min(Version(goal.0 + 1)))?;
    }
    let lag = records.lag(&transaction).await?;
    let dispatch = Dispatch {
        shop: &shop,
        transaction: &transaction,
        task: &task,
        records,
        done,
        batch,
        goal,
        begin: Position {
            version,
            file: FILE.find(&task)?.unwrap_or_default(),
            block: BLOCK.find(&task)?.unwrap_or(0),
        },
        quota: Quota {
            batch: BATCH.demand(&task)?,
            remaining,
        },
        lag,
    };
    match batch == Batch::New && lag > dispatch.tolerated_lag() {
        true => dispatch.wait_for_applying().await,
        false => dispatch.proceed().await,
    }
}

impl<D: Depot> Dispatch<'_, D> {
    fn tolerated_lag(&self) -> i64 {
        match self.shop.host().misbehaves(IMPATIENT, Odds::Usual) {
            true => 1,
            false => self.shop.knobs().versions_per_second * TOLERATED_SECONDS,
        }
    }

    async fn pause(&self) -> Result<(), Fault> {
        let seconds = self.shop.knobs().spin_seconds;
        self.shop
            .host()
            .pause(seconds, Urgency::DEFAULT_DELAY)
            .await
    }

    async fn order(&self, order: DispatchOrder) -> Result<(), Fault> {
        order_restore_dispatch(self.shop, self.transaction, &self.records, order)
            .await
            .map(|_| ())
    }

    fn event(&self) -> Event {
        unsigned(Severity::Info, c"FileRestoreDispatch")
            .detail(c"RestoreUID", self.records.job())
            .detail(c"BeginVersion", self.begin.version.0)
    }

    fn event_at_block(&self) -> Event {
        let file = String::from_utf8_lossy(&self.begin.file).into_owned();
        self.event()
            .detail(c"BeginFile", file)
            .detail(c"BeginBlock", self.begin.block)
    }

    fn report(&self, event: Event) {
        self.shop.host().report(event);
    }

    async fn wait_for_applying(&self) -> Result<(), Fault> {
        self.pause().await?;
        let position = Position::start_of(self.begin.version);
        self.order(DispatchOrder::next(position, self.quota))
            .await?;
        self.report(
            self.event()
                .detail(c"ApplyLag", self.lag)
                .detail(c"BatchSize", self.quota.batch)
                .detail(c"Decision", "too_far_behind")
                .detail(c"TaskInstance", 0_i64),
        );
        self.shop.finish(self.transaction, self.task)
    }

    async fn proceed(&self) -> Result<(), Fault> {
        let most = match self.shop.host().misbehaves(ONE_FILE, Odds::Usual) {
            true => 1,
            false => self.shop.knobs().restore_tasks,
        };
        let from = RestoreFile::first_at(self.begin.version, self.begin.file.clone());
        let files = self.records.files();
        let files = files
            .list(self.transaction, Some(&from), most as usize)
            .await?
            .items;
        let blocks = self.batch_milestone().await?;
        match files.is_empty() {
            true => self.follow_last_file(blocks).await?,
            false => self.spread(&files, most, blocks).await?,
        }
        Ok(())
    }

    async fn batch_milestone(&self) -> Result<Milestone, Fault> {
        let stored = self.records.batch_milestone();
        match self.batch {
            Batch::Continued => {
                let key = stored.get(self.transaction).await?;
                Ok(self.shop.milestone(key.unwrap_or_default()))
            }
            Batch::New => {
                let blocks = self.shop.create_milestone(self.transaction)?;
                stored.set(self.transaction, blocks.key())?;
                Ok(blocks)
            }
        }
    }

    async fn settle(&self) -> Result<(), Fault> {
        match self.batch {
            Batch::Continued => {
                let done = self.done.clone();
                self.shop
                    .settle_with(done, self.transaction, self.task)
                    .await
            }
            Batch::New => self.shop.finish(self.transaction, self.task),
        }
    }

    async fn follow_last_file(&self, blocks: Milestone) -> Result<(), Fault> {
        let fresh = Quota {
            batch: self.quota.batch,
            remaining: 0,
        };
        match self.batch {
            Batch::Continued => {
                let position = Position::start_of(Version(self.goal.0 + 1));
                self.order(DispatchOrder {
                    after: Some(blocks),
                    ..DispatchOrder::next(position, fresh)
                })
                .await?;
                self.report_towards_goal(c"Decision", "end_of_final_batch");
            }
            Batch::New if self.begin.version < self.goal => {
                let position = Position::start_of(self.goal);
                self.order(DispatchOrder::next(position, fresh)).await?;
                self.report_towards_goal(c"Decision", "apply_to_restore_version");
            }
            Batch::New if self.lag == 0 => {
                order_restore_completion(self.shop, self.transaction, &self.records).await?;
                self.report(
                    self.event_at_block()
                        .detail(c"ApplyLag", self.lag)
                        .detail(c"Decision", "restore_complete")
                        .detail(c"TaskInstance", 0_i64),
                );
            }
            Batch::New => {
                self.pause().await?;
                let position = Position::start_of(self.begin.version);
                self.order(DispatchOrder::next(position, fresh)).await?;
                self.report(
                    self.event()
                        .detail(c"ApplyLag", self.lag)
                        .detail(c"Decision", "apply_still_behind")
                        .detail(c"TaskInstance", 0_i64),
                );
            }
        }
        self.settle().await
    }

    fn report_towards_goal(&self, name: &'static CStr, decision: &'static str) {
        self.report(
            self.event_at_block()
                .detail(c"RestoreVersion", self.goal.0)
                .detail(c"ApplyLag", self.lag)
                .detail(name, decision)
                .detail(c"TaskInstance", 0_i64),
        );
    }

    async fn spread(
        &self,
        files: &[RestoreFile],
        most: i64,
        blocks: Milestone,
    ) -> Result<(), Fault> {
        let mut spread = Spread {
            next: Position {
                version: files.first().ok_or(MISSING)?.version,
                ..self.begin.clone()
            },
            remaining: match self.batch {
                Batch::New => self.quota.batch,
                Batch::Continued => self.quota.remaining,
            },
            room: most,
            files: 0,
            orders: Vec::new(),
            stage: Stage::Going,
        };
        let mut left = files.iter();
        while let (Stage::Going, Some(file)) = (spread.stage, left.next()) {
            spread.take(self, file, &blocks);
        }
        match spread.orders.is_empty() {
            true => self.widen(spread, blocks).await,
            false => self.follow(spread, blocks, most).await,
        }
    }

    async fn widen(&self, spread: Spread, blocks: Milestone) -> Result<(), Fault> {
        let (batch, decision) = match spread.files {
            0 => (self.quota.batch * 2, "increased_batch_size"),
            _ => (self.quota.batch, "all_files_were_empty"),
        };
        let quota = Quota {
            batch,
            remaining: spread.remaining,
        };
        self.report(
            self.event_at_block()
                .detail(c"EndVersion", spread.next.version.0)
                .detail(c"ApplyLag", self.lag)
                .detail(c"BatchSize", quota.batch)
                .detail(c"Decision", decision)
                .detail(c"TaskInstance", 0_i64)
                .detail(c"RemainingInBatch", quota.remaining),
        );
        self.order(DispatchOrder {
            completion: Completion::Joining(blocks),
            ..DispatchOrder::next(spread.next, quota)
        })
        .await?;
        self.settle().await
    }

    async fn follow(&self, spread: Spread, blocks: Milestone, most: i64) -> Result<(), Fault> {
        let dispatched = most - spread.room;
        self.records
            .blocks_dispatched()
            .add(self.transaction, dispatched)?;
        let remaining = match spread.next.file.is_empty() {
            true => spread.remaining,
            false => spread.remaining.max(1),
        };
        let quota = Quota {
            batch: self.quota.batch,
            remaining: remaining.max(0),
        };
        let end = spread.next.version;
        let next = DispatchOrder::next(spread.next, quota);
        let next = match Batch::from(remaining) {
            Batch::Continued => DispatchOrder {
                completion: Completion::Joining(blocks),
                ..next
            },
            Batch::New => DispatchOrder {
                after: Some(blocks),
                ..next
            },
        };
        let (shop, transaction) = (self.shop.clone(), self.transaction.clone());
        let records = self.records.clone();
        let next = Actor::launch(async move {
            order_restore_dispatch(&shop, &transaction, &records, next).await
        });
        try_join_all(spread.orders.into_iter().chain([next])).await?;
        self.settle().await?;
        self.report(
            self.event_at_block()
                .detail(c"EndVersion", end.0)
                .detail(c"ApplyLag", self.lag)
                .detail(c"BatchSize", self.quota.batch)
                .detail(c"Decision", "dispatched_files")
                .detail(c"FilesDispatched", spread.files)
                .detail(c"BlocksDispatched", dispatched)
                .detail(c"TaskInstance", 0_i64)
                .detail(c"RemainingInBatch", remaining),
        );
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Going,
    Stopped,
}

struct Spread {
    next: Position,
    remaining: i64,
    room: i64,
    files: usize,
    orders: Vec<Actor<Bytes>>,
    stage: Stage,
}

impl Spread {
    fn take<D: Depot>(
        &mut self,
        dispatch: &Dispatch<'_, D>,
        file: &RestoreFile,
        blocks: &Milestone,
    ) {
        match file.version != self.next.version && self.remaining <= 0 {
            true => {
                self.next = Position::start_of(Version(self.next.version.0 + 1));
                self.stage = Stage::Stopped;
            }
            false => {
                self.next.version = file.version;
                self.next.file = file.name.clone();
                self.take_blocks(dispatch, file, blocks);
                match self.room {
                    0 => self.stage = Stage::Stopped,
                    _ => {
                        self.next.file = [self.next.file.as_ref(), b"\0"].concat().into();
                        self.next.block = 0;
                        self.files += 1;
                        dispatch.report(
                            unsigned(Severity::Info, c"FileRestoreDispatchedFile")
                                .repeated(Repetition::OncePerMinute)
                                .detail(c"RestoreUID", dispatch.records.job())
                                .detail(c"FileName", file.label())
                                .detail(c"TaskInstance", 0_i64),
                        );
                    }
                }
            }
        }
    }

    fn take_blocks<D: Depot>(
        &mut self,
        dispatch: &Dispatch<'_, D>,
        file: &RestoreFile,
        blocks: &Milestone,
    ) {
        while self.room > 0 && self.next.block * file.block_bytes < file.bytes {
            let offset = self.next.block * file.block_bytes;
            let order = BlockOrder {
                file: file.clone(),
                block: Block {
                    offset,
                    bytes: file.block_bytes.min(file.bytes - offset),
                },
                batch: blocks.clone(),
            };
            self.orders.push(begin_block_order(
                dispatch.shop,
                dispatch.transaction,
                &dispatch.records,
                order,
            ));
            self.next.block += 1;
            self.room -= 1;
            self.remaining -= 1;
        }
    }
}
