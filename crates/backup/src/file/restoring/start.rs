use crate::file::restoring::dispatch::order_restore_dispatch;
use crate::file::restoring::records::blame_restore;
use std::cell::Cell;

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use crate::{
    database::{Database, Dialect, Transaction, persevere},
    file::{
        depot::{ACCESS, Archive, Completion, Consistency, Depot, Errand, Shop, Trade, Wanted},
        restoring::{
            dispatch::{DispatchOrder, Position, Quota},
            records::{RestoreFile, RestoreRecords, RestoreState, abort_restore},
        },
        schema::{MISSING, Parameter},
    },
    keys::INVALID,
    task_bucket::workshop::TransactionOf,
    trace::unsigned,
};

pub const TRADE: Trade = Trade {
    name: "restore_start",
    version: 1,
};
const FIRST: Parameter<Version> = Parameter::named("firstVersion");
const LEAST_VERSION: &[u8] = b"\xff/minRequiredCommitVersion";
const NO_DATA: Fault = Fault::genuine(ErrorCode(2363));
const UNEXPECTED: Fault = Fault::genuine(ErrorCode(2301));
const TRANSACTION_BYTES: usize = 1_000_000;

pub async fn order_restore<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    records: &RestoreRecords,
    completion: Completion,
) -> Result<Bytes, Fault> {
    shop.send(transaction, Errand::new(TRADE, &records.0, completion))
        .await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Snapshot {
    Consistent,
    Inconsistent,
    Unused,
}

struct Goal<A> {
    archive: A,
    begin: Version,
    version: Version,
    ranges: Vec<KeyRange>,
    snapshot: Snapshot,
    logs: Logs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Logs {
    Applied,
    Ignored,
}

struct Selected {
    begin: Version,
    first_consistent: Version,
    files: Vec<RestoreFile>,
}

struct Starting<'a, D: Depot> {
    shop: &'a Shop<D>,
    database: &'a D::Database,
    task: &'a D::Task,
    transaction: TransactionOf<D>,
    records: RestoreRecords,
}

pub async fn execute<D: Depot>(
    shop: Shop<D>,
    database: D::Database,
    task: D::Task,
) -> Result<(), Fault> {
    let starting = Starting {
        shop: &shop,
        database: &database,
        task: &task,
        transaction: database.begin(Dialect::ReadsItsWrites),
        records: RestoreRecords::of_task(&task)?,
    };
    match starting.read_goal().await? {
        None => Ok(()),
        Some(goal) => {
            starting.outgrow(goal.version).await?;
            let selected = goal.select().await?;
            FIRST.set(&task, &selected.begin);
            starting.record_consistency(&selected).await?;
            starting.record_files(&selected.files).await
        }
    }
}

impl<D: Depot> Starting<'_, D> {
    async fn read_goal(&self) -> Result<Option<Goal<D::Archive>>, Fault> {
        let (shop, records) = (self.shop, &self.records);
        persevere(&self.transaction, &ACCESS, async |transaction| {
            shop.check_version(self.database, self.task, TRADE).await?;
            let begin = records.begin().get(transaction).await?;
            let version = records.version().demand(transaction).await?;
            let ranges = records.ranges(shop, transaction).await?;
            let only_logs = records.applies_only_logs().get(transaction).await?;
            let inconsistent = records
                .takes_inconsistent_snapshot()
                .get(transaction)
                .await?;
            shop.keep_running(transaction, self.task).await?;
            let state = records.state().get(transaction).await?;
            match state.unwrap_or(RestoreState::Uninitialized) {
                RestoreState::Queued | RestoreState::Starting => {
                    records.state().set(transaction, &RestoreState::Starting)?;
                    records.files().clear(transaction)?;
                    records.block_count().clear(transaction)?;
                    records.file_count().clear(transaction)?;
                    let described = transaction.property(&records.container()).await?;
                    let archive = shop.depot.archive(&described.ok_or(MISSING)?)?;
                    let archive = archive.through_proxy()?;
                    transaction.commit().await?;
                    Ok(Some(Goal {
                        archive,
                        begin: begin.filter(|begin| *begin != INVALID).unwrap_or_default(),
                        version,
                        ranges,
                        snapshot: match (only_logs, inconsistent) {
                            (Some(true), _) => Snapshot::Unused,
                            (_, Some(true)) => Snapshot::Inconsistent,
                            _ => Snapshot::Consistent,
                        },
                        logs: match inconsistent {
                            Some(true) => Logs::Ignored,
                            _ => Logs::Applied,
                        },
                    }))
                }
                state => {
                    let number = state as i64;
                    let message =
                        format!("StartFullRestore: Encountered unexpected state({number})");
                    blame_restore(shop, self.database, records, UNEXPECTED, message).await?;
                    Ok(None)
                }
            }
        })
        .await
    }

    async fn outgrow(&self, goal: Version) -> Result<(), Fault> {
        self.transaction.reset()?;
        let mut now = goal;
        while now <= goal {
            now = persevere(&self.transaction, &ACCESS, async |transaction| {
                let now = transaction.read_version().await?;
                self.shop.host().report(
                    unsigned(Severity::Info, c"FileRestoreVersionUpgrade")
                        .detail(c"RestoreVersion", goal.0)
                        .detail(c"Dest", now.0),
                );
                if now <= goal {
                    transaction.set(LEAST_VERSION, &(goal.0 + 1).to_le_bytes())?;
                    transaction.commit().await?;
                }
                Ok(now)
            })
            .await?;
        }
        Ok(())
    }

    async fn record_consistency(&self, selected: &Selected) -> Result<(), Fault> {
        self.transaction.reset()?;
        persevere(&self.transaction, &ACCESS, async |transaction| {
            self.records
                .first_consistent()
                .set(transaction, &selected.first_consistent)?;
            transaction.commit().await
        })
        .await
    }

    async fn record_files(&self, files: &[RestoreFile]) -> Result<(), Fault> {
        self.transaction.reset()?;
        let start = Cell::new(0);
        while start.get() < files.len() {
            let next = persevere(&self.transaction, &ACCESS, async |transaction| {
                self.shop.keep_running(transaction, self.task).await?;
                self.record_some(transaction, &files[start.get()..]).await
            })
            .await?;
            start.set(start.get() + next);
            self.transaction.reset()?;
        }
        Ok(())
    }

    async fn record_some(
        &self,
        transaction: &TransactionOf<D>,
        files: &[RestoreFile],
    ) -> Result<usize, Fault> {
        let listed = self.records.files();
        let (mut taken, mut bytes, mut blocks) = (0, 0, 0);
        while taken < files.len() && bytes < TRANSACTION_BYTES {
            bytes += listed.insert(transaction, &files[taken])?;
            blocks += files[taken].blocks()?;
            taken += 1;
        }
        self.records.file_count().add(transaction, taken as i64)?;
        self.records.block_count().add(transaction, blocks)?;
        transaction.commit().await?;
        self.shop.host().report(
            unsigned(Severity::Info, c"FileRestoreLoadedFiles")
                .detail(c"RestoreUID", self.records.job())
                .detail(c"FileCount", taken)
                .detail(c"FileBlockCount", blocks)
                .detail(c"TransactionBytes", bytes)
                .detail(c"TaskInstance", 0_i64),
        );
        Ok(taken)
    }
}

impl<A: Archive> Goal<A> {
    async fn select(&self) -> Result<Selected, Fault> {
        let wanted = Wanted {
            version: self.version,
            begin: self.begin,
            ranges: &self.ranges,
            consistency: match self.snapshot {
                Snapshot::Unused => Consistency::LogsOnly,
                Snapshot::Consistent | Snapshot::Inconsistent => Consistency::Complete,
            },
        };
        let found = self.archive.restorable(wanted).await?.ok_or(NO_DATA)?;
        let versions = || found.ranges.iter().map(|file| file.version);
        let first = versions().next().unwrap_or(INVALID);
        let first_consistent = match self.snapshot {
            Snapshot::Unused => self.begin,
            Snapshot::Consistent => versions().max().unwrap_or(INVALID),
            Snapshot::Inconsistent => {
                versions()
                    .skip(1)
                    .fold(first, |known, version| match known == version {
                        true => version,
                        false => INVALID,
                    })
            }
        };
        let ranges = match self.snapshot {
            Snapshot::Unused => Vec::new(),
            Snapshot::Consistent | Snapshot::Inconsistent => found.ranges,
        };
        let logs = match self.logs {
            Logs::Applied => found.logs,
            Logs::Ignored => Vec::new(),
        };
        Ok(Selected {
            begin: match self.snapshot {
                Snapshot::Unused => self.begin,
                Snapshot::Consistent | Snapshot::Inconsistent => found.snapshot_begin,
            },
            first_consistent,
            files: ranges.into_iter().chain(logs).collect(),
        })
    }
}

pub async fn finish<D: Depot>(
    shop: Shop<D>,
    transaction: TransactionOf<D>,
    task: D::Task,
) -> Result<(), Fault> {
    let records = RestoreRecords::of_task(&task)?;
    match FIRST.find(&task)?.filter(|first| *first != INVALID) {
        None => {
            let database = shop.depot.database_of(&transaction);
            let message = "StartFullRestore: The backup had no data.".into();
            blame_restore(&shop, &database, &records, NO_DATA, message).await?;
            let tag = records.0.tag().get(&transaction).await?;
            abort_restore(&transaction, &tag.unwrap_or_default())
                .await
                .map(|_| ())
        }
        Some(first) => {
            records.state().set(&transaction, &RestoreState::Running)?;
            records.begin_applying_at(&transaction, first)?;
            records.apply_until(&transaction, first)?;
            let quota = Quota {
                batch: shop.knobs().restore_batch,
                remaining: 0,
            };
            let order = DispatchOrder::next(Position::start_of(Version(0)), quota);
            order_restore_dispatch(&shop, &transaction, &records, order).await?;
            shop.finish(&transaction, &task)
        }
    }
}
