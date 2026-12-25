use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;

use crate::{
    database::{Database, Dialect, Transaction, persevere},
    file::{
        depot::{ACCESS, Completion, Shop, Trade},
        logs::Erasure,
    },
    replica::{
        mirror::Mirror,
        order::{Order, check_version},
        records::{
            BEGIN_VERSION, DESTINATION, END_VERSION, FOLDER, ReplicaRecords, version_at, version_of,
        },
    },
    task_bucket::{task::Task, workshop::TransactionOf},
};

pub const TRADE: Trade = Trade {
    name: "dr_erase_log_range",
    version: 1,
};
const UNUSED_BEGIN: i32 = 1;

pub fn order_erasure(parent: &impl Task, end: Version, completion: Completion) -> Order {
    Order::within(parent, TRADE, completion)
        .urgent()
        .with(BEGIN_VERSION, UNUSED_BEGIN.to_le_bytes().to_vec())
        .at(END_VERSION, end)
}

pub enum Turn {
    Current,
    Replaced,
}

pub struct ReplicaErasure {
    pub records: ReplicaRecords,
    pub destination: Bytes,
    pub until: Option<Version>,
    pub folder: Version,
}

impl ReplicaErasure {
    pub fn of_task(task: &impl Task, until: Option<Version>) -> Result<Self, Fault> {
        Ok(Self {
            records: ReplicaRecords::of_task(task),
            destination: task.demand(DESTINATION.as_bytes()),
            until,
            folder: version_of(task, FOLDER)?,
        })
    }

    pub async fn turn(&self, transaction: &impl Transaction) -> Result<Turn, Fault> {
        let folder = self.records.source_state(FOLDER);
        let latest = version_at(transaction, &folder).await?;
        Ok(match latest.is_some_and(|latest| latest > self.folder) {
            true => Turn::Replaced,
            false => Turn::Current,
        })
    }

    pub async fn perform<M: Mirror>(
        &self,
        shop: &Shop<M>,
        transaction: &TransactionOf<M>,
    ) -> Result<(), Fault> {
        match self.destination.is_empty() {
            true => Ok(()),
            false => {
                ACCESS
                    .iter()
                    .try_for_each(|privilege| transaction.claim(*privilege))?;
                match self.turn(transaction).await? {
                    Turn::Replaced => Ok(()),
                    Turn::Current => {
                        erasure(shop, &self.records.log, &self.destination, self.until)
                            .perform(shop.host(), transaction)
                            .await
                    }
                }
            }
        }
    }
}

pub fn erasure<'a, M: Mirror>(
    shop: &Shop<M>,
    log: &'a [u8],
    destination: &'a [u8],
    until: Option<Version>,
) -> Erasure<'a> {
    Erasure {
        job: log,
        destination,
        until,
        versions_per_hash: shop.depot.knobs().hashed_versions,
        rows: shop.depot.knobs().row_limit as usize,
    }
}

pub async fn execute<M: Mirror>(
    shop: Shop<M>,
    database: M::Database,
    task: M::Task,
) -> Result<(), Fault> {
    check_version(&shop, &database, &task, TRADE).await?;
    let transaction = shop.depot.source().begin(Dialect::ReadsItsWrites);
    persevere(&transaction, &[], async |transaction| {
        let until = version_of(&task, END_VERSION)?;
        ReplicaErasure::of_task(&task, Some(until))?
            .perform(&shop, transaction)
            .await?;
        transaction.commit().await
    })
    .await
}

pub async fn finish<M: Mirror>(
    shop: Shop<M>,
    transaction: TransactionOf<M>,
    task: M::Task,
) -> Result<(), Fault> {
    shop.settle(&transaction, &task).await
}
