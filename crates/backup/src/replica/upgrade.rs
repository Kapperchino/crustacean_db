use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use crate::{
    config::Ranges,
    database::{Database, Dialect, Transaction, persevere},
    file::{
        depot::{ACCESS, Completion, Shop, Trade},
        logs::LATEST_VERSIONS,
        shared_stream::SharedStream,
    },
    replica::{
        agency::{Abort, Destination, Generation, Partners, Patience, abort_replica},
        log_rounds::{LATER_TRADE, Round, order_round},
        mirror::Mirror,
        order::{Order, check_version, signal},
        records::{
            BEGIN_VERSION, DESTINATION, DR_VERSION, FOLDER, LATEST_DR_VERSION, RANGES,
            ReplicaRecords, STATE_TAG, version_at, version_of,
        },
    },
    task_bucket::{task::Task, workshop::TransactionOf},
    trace::{Printable, unsigned},
};

pub const ABORT_TRADE: Trade = Trade {
    name: "dr_abort_legacy_backup",
    version: 1,
};
pub const UPGRADE_TRADE: Trade = Trade {
    name: "db_copy_diff_logs",
    version: 1,
};

fn order_abort(parent: &impl Task, completion: Completion) -> Order {
    Order::within(parent, ABORT_TRADE, completion).urgent()
}

pub async fn execute_abort<M: Mirror>(
    shop: Shop<M>,
    database: M::Database,
    task: M::Task,
) -> Result<(), Fault> {
    let _agent = shop.depot.meet_agent();
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let tag = persevere(&transaction, &ACCESS, async |transaction| {
        let key = ReplicaRecords::of_task(&task).state(STATE_TAG);
        transaction.get(&key).await
    })
    .await?;
    match tag {
        None => Ok(()),
        Some(tag) => {
            shop.host().report(
                unsigned(Severity::Info, c"DBA_AbortOldBackup")
                    .detail(c"TagName", Printable(&tag).to_string()),
            );
            let abort = Abort {
                tag,
                patience: Patience::Endless,
                generation: Generation::Legacy,
                partners: Partners::Both,
                destination: Destination::Optional,
            };
            abort_replica(&shop, &database, &abort).await
        }
    }
}

pub async fn finish_abort<M: Mirror>(
    shop: Shop<M>,
    transaction: TransactionOf<M>,
    task: M::Task,
) -> Result<(), Fault> {
    shop.finish(&transaction, &task)
}

pub async fn finish_skipped<M: Mirror>(
    shop: Shop<M>,
    transaction: TransactionOf<M>,
    task: M::Task,
) -> Result<(), Fault> {
    shop.settle(&transaction, &task).await
}

enum Subscribing {
    Subscribed,
    Refused,
}

pub async fn execute_upgrade<M: Mirror>(
    shop: Shop<M>,
    database: M::Database,
    task: M::Task,
) -> Result<(), Fault> {
    let records = ReplicaRecords::of_task(&task);
    check_version(&shop, &database, &task, UPGRADE_TRADE).await?;
    let reading = database.begin(Dialect::ReadsItsWrites);
    let ranges = persevere(&reading, &ACCESS, async |transaction| {
        shop.keep_running(transaction, &task).await?;
        let ranges = transaction.get(&records.setting(RANGES)).await?;
        ranges.as_ref().map(Ranges::from_list).transpose()
    })
    .await?;
    match ranges {
        None => Ok(()),
        Some(ranges) => {
            let subscribing = shop.depot.source().begin(Dialect::ReadsItsWrites);
            let outcome = persevere(&subscribing, &ACCESS, async |transaction| {
                subscribe(&shop, transaction, &task, &records, &ranges).await
            })
            .await?;
            match outcome {
                Subscribing::Refused => {}
                Subscribing::Subscribed => task.set(DESTINATION.as_bytes(), &records.log),
            }
            Ok(())
        }
    }
}

async fn subscribe<M: Mirror>(
    shop: &Shop<M>,
    transaction: &TransactionOf<M>,
    task: &M::Task,
    records: &ReplicaRecords,
    ranges: &Ranges,
) -> Result<Subscribing, Fault> {
    let latest = version_at(transaction, &records.source_state(FOLDER)).await?;
    let own = version_of(task, FOLDER)?;
    match latest.is_some_and(|latest| latest > own) {
        true => Ok(Subscribing::Refused),
        false => {
            let stream = SharedStream::of(&ranges.0, &shop.depot.standard_ranges());
            let taken = match &stream {
                None => None,
                Some(stream) => {
                    let rows = shop.depot.knobs().row_limit as usize;
                    stream.find(transaction, rows).await?
                }
            };
            match taken {
                Some(taken) if taken != records.log => Ok(Subscribing::Refused),
                Some(_) => Ok(Subscribing::Subscribed),
                None => {
                    stream
                        .iter()
                        .try_for_each(|stream| transaction.set(&stream.key(), &records.log))?;
                    let latest = [LATEST_VERSIONS, &records.log, &records.log].concat();
                    transaction.set(&latest, &task.demand(BEGIN_VERSION.as_bytes()))?;
                    transaction.commit().await?;
                    Ok(Subscribing::Subscribed)
                }
            }
        }
    }
}

pub async fn finish_upgrade<M: Mirror>(
    shop: Shop<M>,
    transaction: TransactionOf<M>,
    task: M::Task,
) -> Result<(), Fault> {
    let database = shop.depot.database_of(&transaction);
    check_version(&shop, &database, &task, UPGRADE_TRADE).await?;
    let done = shop.done(&task);
    let destination: Bytes = task.demand(DESTINATION.as_bytes());
    match destination.is_empty() {
        true => {
            shop.host().report(unsigned(
                Severity::Info,
                c"DBA_CopyDiffLogsUpgradeTaskFuncAbortInUpgrade",
            ));
            order_abort(&task, signal(&done))
                .send(&shop, &transaction)
                .await?;
        }
        false => {
            let round = Round {
                previous: Version(0),
                begin: version_of(&task, BEGIN_VERSION)?,
            };
            let records = ReplicaRecords::of_task(&task);
            transaction.set(&records.setting(DESTINATION), &destination)?;
            transaction.set(
                &records.setting(DR_VERSION),
                &LATEST_DR_VERSION.to_le_bytes(),
            )?;
            order_round(&task, LATER_TRADE, round, signal(&done))
                .send(&shop, &transaction)
                .await?;
        }
    }
    shop.finish(&transaction, &task)
}
