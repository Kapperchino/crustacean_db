use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use crate::{
    database::{Database, Dialect, Privilege, Transaction, persevere},
    file::{
        depot::{ACCESS, Completion, Shop, Trade},
        status::BackupState,
    },
    replica::{
        erase_logs::{ReplicaErasure, Turn},
        mirror::{Mirror, avoid_spinning, read_source_version},
        order::{Order, check_version, signal},
        records::{
            APPLIED_BEGIN, APPLIED_END, COPIED_LOGS, COPY_STOPS_AT, ReplicaRecords, STATUS,
            set_status, version_at, version_value,
        },
    },
    task_bucket::{task::Task, workshop::TransactionOf},
    trace::unsigned,
};

pub const RANGES_TRADE: Trade = Trade {
    name: "dr_finish_full_backup",
    version: 1,
};
pub const TRADE: Trade = Trade {
    name: "dr_finished_full_backup",
    version: 1,
};
const AGAIN: &str = "insertTask";
const NEVER: Version = Version(-1);

enum Application {
    Behind,
    Complete,
}

pub fn order_range_conclusion(parent: &impl Task, completion: Completion) -> Order {
    Order::within(parent, RANGES_TRADE, completion)
}

pub fn order_conclusion(parent: &impl Task, completion: Completion) -> Order {
    Order::within(parent, TRADE, completion)
}

pub async fn finish_ranges<M: Mirror>(
    shop: Shop<M>,
    transaction: TransactionOf<M>,
    task: M::Task,
) -> Result<(), Fault> {
    let records = ReplicaRecords::of_task(&task);
    let database = shop.depot.database_of(&transaction);
    check_version(&shop, &database, &task, RANGES_TRADE).await?;
    let stop = read_source_version(&shop)?.await?;
    transaction.set(&records.state(COPY_STOPS_AT), &version_value(stop))?;
    shop.host()
        .report(unsigned(Severity::Info, c"DBA_FinishFullBackup").detail(c"CopyStop", stop.0));
    shop.finish(&transaction, &task)
}

pub async fn execute<M: Mirror>(
    shop: Shop<M>,
    database: M::Database,
    task: M::Task,
) -> Result<(), Fault> {
    database.discard_unbound(Dialect::Native);
    check_version(&shop, &database, &task, TRADE).await?;
    let records = ReplicaRecords::of_task(&task);
    let applying = database.begin_untraced(Dialect::Native);
    let application = persevere(&applying, &[Privilege::LockAware], async |transaction| {
        let begin = version_at(transaction, &records.under(APPLIED_BEGIN)).await?;
        let end = version_at(transaction, &records.under(APPLIED_END)).await?;
        match begin.unwrap_or(NEVER) < end.unwrap_or(NEVER) {
            false => Ok(Application::Complete),
            true => {
                avoid_spinning(&shop).await?;
                Ok(Application::Behind)
            }
        }
    })
    .await?;
    match application {
        Application::Behind => {
            task.set(AGAIN.as_bytes(), b"");
            Ok(())
        }
        Application::Complete => forget_logs(&shop, &task).await,
    }
}

async fn forget_logs<M: Mirror>(shop: &Shop<M>, task: &M::Task) -> Result<(), Fault> {
    let transaction = shop.depot.source().begin(Dialect::ReadsItsWrites);
    let erasure = ReplicaErasure::of_task(task, None)?;
    persevere(&transaction, &ACCESS, async |transaction| {
        match erasure.turn(transaction).await? {
            Turn::Replaced => Ok(()),
            Turn::Current => {
                erasure.perform(shop, transaction).await?;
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
    match task.find(AGAIN.as_bytes()) {
        Some(_) => {
            let done = shop.done(&task);
            order_conclusion(&task, signal(&done))
                .send(&shop, &transaction)
                .await?;
        }
        None => {
            transaction.claim(Privilege::FirstProxy)?;
            let copied: Bytes = records.under(COPIED_LOGS);
            transaction.clear(&KeyRange::starting_with(copied))?;
            transaction.clear(&records.config().range())?;
            set_status(&transaction, &records.state(STATUS), BackupState::Completed)?;
        }
    }
    shop.finish(&transaction, &task)
}
