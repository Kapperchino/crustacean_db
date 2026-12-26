use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host};

use crate::{
    database::{Attempt, Database, Dialect, Transaction},
    file::{
        depot::{ACCESS, Depot, Shop},
        restoring::records::{lock, unlock},
        shards::LAST,
    },
    trace::unsigned,
    uid::Uid,
};

const LOCKED: Fault = Fault::genuine(ErrorCode(1038));
const NORMAL_END: &[u8] = b"\xff";

pub fn normal_keys() -> KeyRange {
    KeyRange::until_key(Bytes::from_static(NORMAL_END))
}

pub fn system_keys() -> KeyRange {
    KeyRange::everything()
        .since(&Bytes::from_static(NORMAL_END))
        .until(&Bytes::from_static(LAST))
}

pub fn claim_access(transaction: &impl Transaction) -> Result<(), Fault> {
    ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))
}

pub fn unless(fault: Fault, last: Fault) -> Result<Fault, Fault> {
    match fault.code == last.code {
        true => Err(fault),
        false => Ok(fault),
    }
}

pub async fn retry_unless_locked(
    transaction: &impl Transaction,
    attempt: impl AsyncFn() -> Result<(), Fault>,
) -> Result<(), Fault> {
    let mut outcome = Attempt::on(transaction).settle(attempt()).await;
    while let Err(fault) = outcome {
        transaction.recover(unless(fault, LOCKED)?).await?;
        outcome = Attempt::on(transaction).settle(attempt()).await;
    }
    outcome
}

pub async fn lock_database<D: Depot>(
    shop: &Shop<D>,
    database: &D::Database,
    job: Uid,
) -> Result<(), Fault> {
    let transaction = database.begin(Dialect::Native);
    let id = shop.depot.unique_id();
    shop.host()
        .report(unsigned(Severity::Info, c"LockDatabaseTransaction").about(id.0));
    transaction.follow(id)?;
    retry_unless_locked(&transaction, async || {
        lock(&transaction, job).await?;
        transaction.commit().await
    })
    .await
}

pub async fn unlock_database(database: &impl Database, job: Uid) -> Result<(), Fault> {
    let transaction = database.begin(Dialect::Native);
    retry_unless_locked(&transaction, async || {
        unlock(&transaction, job).await?;
        transaction.commit().await
    })
    .await
}
