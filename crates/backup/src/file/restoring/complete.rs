use bytes::Bytes;
use crustacean_runtime::fault::Fault;

use crate::{
    database::Transaction,
    file::{
        depot::{Completion, Depot, Errand, Shop, Trade},
        restoring::records::{RangeVersions, RestoreRecords, RestoreState, unlock},
    },
    task_bucket::workshop::TransactionOf,
};

pub const TRADE: Trade = Trade {
    name: "restore_complete",
    version: 1,
};
const METADATA_VERSION: &[u8] = b"\xff/metadataVersion";
const STAMP: [u8; 14] = [0; 14];

pub async fn order_restore_completion<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    records: &RestoreRecords,
) -> Result<Bytes, Fault> {
    let completion = Completion::Signalling(Bytes::new());
    shop.send(transaction, Errand::new(TRADE, &records.0, completion))
        .await
}

pub async fn finish<D: Depot>(
    shop: Shop<D>,
    transaction: TransactionOf<D>,
    task: D::Task,
) -> Result<(), Fault> {
    let database = shop.depot.database_of(&transaction);
    shop.check_version(&database, &task, TRADE).await?;
    let records = RestoreRecords::of_task(&task)?;
    records
        .state()
        .set(&transaction, &RestoreState::Completed)?;
    let unlocks = records.unlocks_afterwards().get(&transaction).await?;
    transaction.stamp(METADATA_VERSION, &STAMP)?;
    records.files().clear(&transaction)?;
    records.stop_applying(&transaction, RangeVersions::Cleared)?;
    shop.finish(&transaction, &task)?;
    match unlocks {
        Some(false) => Ok(()),
        _ => unlock(&transaction, records.job()).await,
    }
}
