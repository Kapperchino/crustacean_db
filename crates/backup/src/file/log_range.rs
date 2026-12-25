use std::{cell::OnceCell, ops::Range, rc::Rc};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Repetition, Severity},
    fault::Fault,
    host::{Host, Odds, Site},
    permits::Permits,
    priority::Priority as Urgency,
};
use futures::future::try_join_all;

use crate::{
    actor::Actor,
    database::{Database, Dialect, Transaction, persevere, transact},
    file::{
        depot::{ACCESS, Archive, Completion, Depot, Errand, Shop, Trade},
        logs::{LOG_PREFIX, log_prefix},
        reading::{Chunks, Ending, Reading},
        records::BackupRecords,
        schema::Parameter,
        writing::LogBlocks,
    },
    services::LogFile,
    task_bucket::{milestone::Milestone, task::Priority, workshop::TransactionOf},
    trace::unsigned,
};

pub const TRADE: Trade = Trade {
    name: "file_backup_write_logs_5.2",
    version: 1,
};
const SPLITS: Parameter<bool> = Parameter::named("addBackupLogRangeTasks");
const BYTES: Parameter<i64> = Parameter::named("fileSize");
const BEGIN: Parameter<Version> = Parameter::named("beginVersion");
const END: Parameter<Version> = Parameter::named("endVersion");
const JOB_BYTES: usize = 16;
const ODD_BLOCK: Site = Site {
    component: "FileBackupAgent",
    number: 3,
};
const ODD_BLOCK_BYTES: Range<i64> = 125_000..4_000_000;

pub struct LogRange {
    pub priority: Priority,
    pub begin: Version,
    pub end: Version,
    pub completion: Completion,
}

impl<D: Depot> Shop<D> {
    pub async fn order_log_range(
        &self,
        transaction: &TransactionOf<D>,
        records: &BackupRecords,
        logs: LogRange,
    ) -> Result<Bytes, Fault> {
        let errand = Errand {
            priority: logs.priority,
            settings: vec![BEGIN.to(&logs.begin), END.to(&logs.end), SPLITS.to(&false)],
            ..Errand::new(TRADE, &records.0, logs.completion)
        };
        self.send(transaction, errand).await
    }

    async fn wait_until_past(
        &self,
        transaction: &TransactionOf<D>,
        task: &D::Task,
        records: &BackupRecords,
        end: Version,
    ) -> Result<D::Archive, Fault> {
        let archive = OnceCell::new();
        let mut outlook = Outlook::Early;
        while let Outlook::Early = outlook {
            outlook = persevere(transaction, &ACCESS, async |transaction| {
                self.keep_running(transaction, task).await?;
                self.open_archive(&archive, transaction, records).await?;
                let now = transaction.read_version().await?;
                match end < now {
                    true => Ok(Outlook::Past),
                    false => {
                        let knobs = self.knobs();
                        let left = (end.0 - now.0) as f64 / knobs.versions_per_second as f64;
                        let seconds = left.max(knobs.least_wait_seconds);
                        self.host().pause(seconds, Urgency::DEFAULT_DELAY).await?;
                        transaction.reset()?;
                        Ok(Outlook::Early)
                    }
                }
            })
            .await?;
        }
        archive
            .into_inner()
            .ok_or_else(|| Fault::violated("the container was opened"))
    }
}

enum Outlook {
    Early,
    Past,
}

pub async fn execute<D: Depot>(
    shop: Shop<D>,
    database: D::Database,
    task: D::Task,
) -> Result<(), Fault> {
    let knobs = *shop.knobs();
    let permits = Permits::new(shop.host().clone(), knobs.lock_bytes);
    shop.check_version(&database, &task, TRADE).await?;
    let versions = BEGIN.demand(&task)?..END.demand(&task)?;
    let records = BackupRecords::of_task(&task)?;
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let archive = shop
        .wait_until_past(&transaction, &task, &records, versions.end)
        .await?;
    let destination = records.destination().demand(&transaction).await?;
    match knobs.blocks().count(&versions) > knobs.log_blocks {
        true => {
            SPLITS.set(&task, &true);
            Ok(())
        }
        false => {
            let ranges = knobs
                .blocks()
                .ranges(&log_prefix(&destination), &versions)?;
            let block_bytes = match shop.host().misbehaves(ODD_BLOCK, Odds::Usual) {
                true => shop.host().between(ODD_BLOCK_BYTES),
                false => knobs.log_file_block_bytes,
            };
            let file = archive
                .create_log(versions.start, versions.end, block_bytes)
                .await?;
            let chunks = Rc::new(Chunks::default());
            let readers: Vec<Actor<()>> = ranges
                .into_iter()
                .map(|range| {
                    let reading = Reading {
                        depot: shop.depot.clone(),
                        database: database.clone(),
                        permits: permits.clone(),
                        chunks: chunks.clone(),
                        range,
                        ending: Ending::Silent,
                    };
                    Actor::launch(reading.run())
                })
                .collect();
            let _ending = Actor::launch({
                let chunks = chunks.clone();
                async move {
                    let end = Fault::genuine(ErrorCode::END_OF_STREAM);
                    let outcome = try_join_all(readers).await;
                    chunks.send(Err(outcome.err().unwrap_or(end)));
                    Ok(())
                }
            });
            let latest = match copied(&permits, &chunks, &file, block_bytes).await {
                Err(fault) if fault.code != ErrorCode::OPERATION_CANCELLED => {
                    let name = file.name();
                    let message = format!("Failed to write to file `{name}'");
                    shop.blame(&database, &records, fault, message).await?;
                    Err(fault)
                }
                settled => settled,
            }?;
            transact(&database, async |transaction| {
                shop.keep_running(transaction, &task).await
            })
            .await?;
            file.finish().await?;
            shop.host().report(
                unsigned(Severity::Info, c"FileBackupWroteLogFile")
                    .repeated(Repetition::OncePerMinute)
                    .detail(c"BackupUID", records.job())
                    .detail(c"Size", file.size())
                    .detail(c"BeginVersion", versions.start.0)
                    .detail(c"EndVersion", versions.end.0)
                    .detail(c"LastReadVersion", latest.0),
            );
            BYTES.set(&task, &file.size());
            Ok(())
        }
    }
}

async fn copied<H: Host>(
    permits: &Permits<H>,
    chunks: &Chunks,
    file: &impl LogFile,
    block_bytes: i64,
) -> Result<Version, Fault> {
    let mut blocks = LogBlocks::new(file.clone(), block_bytes);
    let mut latest = Version(0);
    let mut next = chunks.next().await;
    while let Ok(chunk) = &next {
        permits.release(chunk.bytes());
        for row in &chunk.rows {
            let key = row.key.slice(LOG_PREFIX.len() + JOB_BYTES..);
            blocks.write_row(&key, &row.value).await?;
            latest = chunk.version;
        }
        next = chunks.next().await;
    }
    match next {
        Err(fault) if fault.code != ErrorCode::END_OF_STREAM => Err(fault),
        _ => Ok(latest),
    }
}

pub async fn finish<D: Depot>(
    shop: Shop<D>,
    transaction: TransactionOf<D>,
    task: D::Task,
) -> Result<(), Fault> {
    let versions = BEGIN.demand(&task)?..END.demand(&task)?;
    let done = shop.done(&task);
    let records = BackupRecords::of_task(&task)?;
    if let Some(bytes) = BYTES.find(&task)? {
        records.log_bytes().add(&transaction, bytes)?;
    }
    match SPLITS.demand(&task)? {
        true => split(&shop, &transaction, &task, &records, done, versions).await?,
        false => shop.reach(done, &transaction).await?,
    }
    shop.finish(&transaction, &task)
}

async fn split<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    task: &D::Task,
    records: &BackupRecords,
    done: Milestone,
    versions: Range<Version>,
) -> Result<(), Fault> {
    ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let knobs = shop.knobs();
    let priority = shop.priority_of(task)?;
    let parts = parts(&versions, knobs.block_versions, knobs.log_blocks);
    let most = knobs.shard_tasks as usize;
    let added = parts.enumerate().take(most + 1).map(|(index, part)| {
        let logs = LogRange {
            priority,
            begin: part.start,
            end: match index < most {
                true => part.end,
                false => versions.end,
            },
            completion: Completion::Joining(done.clone()),
        };
        let (shop, transaction) = (shop.clone(), transaction.clone());
        let records = records.clone();
        Actor::launch(async move { shop.order_log_range(&transaction, &records, logs).await })
    });
    try_join_all(added.collect::<Vec<_>>()).await.map(|_| ())
}

fn parts(
    versions: &Range<Version>,
    block: i64,
    blocks: i64,
) -> impl Iterator<Item = Range<Version>> {
    let (begin, end) = (versions.start.0, versions.end.0);
    let last = (end + block - 1) / block;
    (begin / block..last)
        .step_by(blocks as usize)
        .map(move |index| {
            let start = begin.max(index * block);
            Version(start)..Version(end.min((index + blocks) * block))
        })
}
