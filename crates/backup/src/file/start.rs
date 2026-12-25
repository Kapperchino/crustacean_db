use crate::file::dispatch_logs::order_log_dispatch;
use crate::file::finished::order_completion;
use crate::file::snapshot::order_snapshot;
use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;

use crate::{
    actor::Actor,
    database::{Database, Dialect, Transaction, persevere},
    file::{
        depot::{ACCESS, Completion, Depot, Errand, Shop, Trade, Workers},
        dispatch_logs::LogDispatch,
        logs::start_logging,
        records::{BackupRecords, Interval},
        schema::Parameter,
        status::BackupState,
    },
    keys::{Job, Jobs, STARTED},
    task_bucket::{task::Priority, workshop::TransactionOf},
};

pub const TRADE: Trade = Trade {
    name: "file_backup_start_5.2",
    version: 1,
};
const BEGIN: Parameter<Version> = Parameter::named("beginVersion");

pub async fn order_start<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    records: &BackupRecords,
    completion: Completion,
) -> Result<Bytes, Fault> {
    shop.send(transaction, Errand::new(TRADE, &records.0, completion))
        .await
}

pub async fn execute<D: Depot>(
    shop: Shop<D>,
    database: D::Database,
    task: D::Task,
) -> Result<(), Fault> {
    shop.check_version(&database, &task, TRADE).await?;
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let records = BackupRecords::of_task(&task)?;
    let partitioned = persevere(&transaction, &ACCESS, async |transaction| {
        let (partitioned, begin) = futures::try_join!(
            records.has_partitioned_logs().get(transaction),
            shop.current_version(transaction),
        )?;
        BEGIN.set(&task, &begin);
        Ok(partitioned)
    })
    .await?;
    let configured = shop.depot.configuration(&database).await?.workers;
    let workers = match (configured, partitioned) {
        (Workers::Disabled, Some(true)) => {
            shop.depot.enable_workers(&database).await?;
            Workers::Enabled
        }
        _ => configured,
    };
    transaction.reset()?;
    persevere(&transaction, &ACCESS, async |transaction| {
        let running = Actor::launch({
            let (shop, transaction, task) = (shop.clone(), transaction.clone(), task.clone());
            async move { shop.keep_running(&transaction, &task).await }
        });
        let (started, reported, partitioned) = futures::try_join!(
            transaction.get(STARTED),
            transaction.get(&records.all_workers_started()),
            records.has_partitioned_logs().get(transaction),
        )?;
        match partitioned {
            Some(true) => {
                enlist(transaction, &records, &task, started.as_ref())?;
                match workers {
                    Workers::Enabled => records.has_workers().set(transaction, &true)?,
                    Workers::Disabled => {}
                }
                let watch = match reported {
                    Some(_) => None,
                    None => Some(transaction.watch(&records.all_workers_started())),
                };
                running.await?;
                transaction.commit().await?;
                match watch {
                    Some(watch) => watch.await,
                    None => Ok(()),
                }
            }
            _ => Ok(()),
        }
    })
    .await
}

fn enlist<T: crate::task_bucket::task::Task>(
    transaction: &impl Transaction,
    records: &BackupRecords,
    task: &T,
    started: Option<&Bytes>,
) -> Result<(), Fault> {
    let Jobs(mut jobs) = started.map_or(Ok(Jobs::default()), Jobs::try_from)?;
    match jobs.iter().find(|job| job.id == records.job()) {
        Some(job) => BEGIN.set(task, &job.version),
        None => jobs.push(Job {
            id: records.job(),
            version: BEGIN.demand(task)?,
        }),
    }
    transaction.set(STARTED, &Bytes::from(&Jobs(jobs)))
}

pub async fn finish<D: Depot>(
    shop: Shop<D>,
    transaction: TransactionOf<D>,
    task: D::Task,
) -> Result<(), Fault> {
    let records = BackupRecords::of_task(&task)?;
    let begin = BEGIN.demand(&task)?;
    let (ranges, destination, partitioned, incremental) = futures::try_join!(
        records.ranges().demand(&transaction),
        records.destination().demand(&transaction),
        records.has_partitioned_logs().get(&transaction),
        records.is_incremental_only().get(&transaction),
    )?;
    match partitioned {
        Some(true) => {}
        _ => ranges
            .0
            .iter()
            .try_for_each(|range| start_logging(&transaction, range, &destination))?,
    }
    records.state().set(&transaction, &BackupState::Running)?;
    let finished = shop.create_milestone(&transaction)?;
    let interval = records.first_interval_seconds().get(&transaction).await?;
    let interval = Interval::Seconds(interval.unwrap_or(0));
    records
        .begin_snapshot(&transaction, shop.knobs(), interval)
        .await?;
    match incremental {
        Some(true) => {}
        _ => {
            let completion = Completion::Joining(finished.clone());
            order_snapshot(&shop, &transaction, &records, completion, None, None).await?;
        }
    }
    let logs = LogDispatch {
        priority: Priority(1),
        previous: Version(0),
        begin,
        completion: Completion::Joining(finished.clone()),
        after: None,
        at: None,
    };
    order_log_dispatch(&shop, &transaction, &records, logs).await?;
    order_completion(&shop, &transaction, &records, finished).await?;
    shop.finish(&transaction, &task)
}
