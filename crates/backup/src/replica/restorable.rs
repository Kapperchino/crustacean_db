use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use crate::{
    database::{Database, Dialect, Privilege, Transaction, persevere},
    file::{
        depot::{Completion, Shop, Trade},
        logs::LATEST_VERSIONS,
        status::BackupState,
    },
    replica::{
        closing::order_conclusion,
        log_rounds::{LATER_TRADE, Round, order_round},
        mirror::Mirror,
        order::{Order, check_version, unsignalled},
        records::{
            DESTINATION, PREVIOUS_VERSION, ReplicaRecords, STATUS, STOPPED_AT, STOPS_WHEN_DONE,
            set_status, version_at, version_of,
        },
    },
    task_bucket::{task::Task, workshop::TransactionOf},
    trace::{Printable, unsigned},
};

pub const TRADE: Trade = Trade {
    name: "dr_backup_restorable",
    version: 1,
};
const NEVER: Version = Version(-1);

pub fn order_restorable(parent: &impl Task, completion: Completion) -> Order {
    Order::within(parent, TRADE, completion)
}

pub async fn execute<M: Mirror>(
    shop: Shop<M>,
    database: M::Database,
    task: M::Task,
) -> Result<(), Fault> {
    database.discard_unbound(Dialect::Native);
    check_version(&shop, &database, &task, TRADE).await?;
    let records = ReplicaRecords::of_task(&task);
    let transaction = shop.depot.source().begin(Dialect::Native);
    let status = records.source_state(STATUS);
    persevere(&transaction, &[Privilege::LockAware], async |transaction| {
        transaction.guard_reads(&KeyRange::single(status.clone()))?;
        set_status(transaction, &status, BackupState::Differential)?;
        let destination = task.demand(DESTINATION.as_bytes());
        let latest = [LATEST_VERSIONS, &destination, &records.log].concat();
        match transaction.get(&latest).await? {
            None => Ok(()),
            Some(previous) => {
                task.set(PREVIOUS_VERSION.as_bytes(), &previous);
                transaction.commit().await
            }
        }
    })
    .await
}

pub async fn finish<M: Mirror>(
    shop: Shop<M>,
    transaction: TransactionOf<M>,
    task: M::Task,
) -> Result<(), Fault> {
    let records = ReplicaRecords::of_task(&task);
    let database = shop.depot.database_of(&transaction);
    check_version(&shop, &database, &task, TRADE).await?;
    let _done = shop.done(&task);
    let restorable = version_at(&transaction, &records.state(STOPPED_AT)).await?;
    let restorable = restorable.unwrap_or(NEVER);
    let stops = transaction.get(&records.setting(STOPS_WHEN_DONE)).await?;
    shop.host().report(
        unsigned(Severity::Info, c"DBA_Complete")
            .detail(c"RestoreVersion", restorable.0)
            .detail(c"Differential", i64::from(stops.is_some()))
            .detail(c"LogUID", Printable(&records.log).to_string()),
    );
    let conclusion = order_conclusion(&task, unsignalled());
    match stops {
        Some(_) => conclusion.send(&shop, &transaction).await?,
        None => {
            set_status(
                &transaction,
                &records.state(STATUS),
                BackupState::Differential,
            )?;
            let copied = shop.create_milestone(&transaction)?;
            let round = Round {
                previous: version_of(&task, PREVIOUS_VERSION)?,
                begin: restorable,
            };
            order_round(
                &task,
                LATER_TRADE,
                round,
                Completion::Joining(copied.clone()),
            )
            .send(&shop, &transaction)
            .await?;
            conclusion.after(copied).send(&shop, &transaction).await?
        }
    };
    shop.finish(&transaction, &task)
}
