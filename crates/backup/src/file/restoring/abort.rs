use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;

use crate::{
    database::{Database, Dialect, Privilege, Transaction, persevere},
    file::restoring::records::{RestoreState, abort_restore},
};

const BARRIER: [Privilege; 3] = [
    Privilege::SystemKeys,
    Privilege::LockAware,
    Privilege::FirstProxy,
];

pub async fn abort_restore_for_good(
    database: &impl Database,
    tag: &Bytes,
) -> Result<RestoreState, Fault> {
    let mut transaction = database.begin(Dialect::ReadsItsWrites);
    let state = persevere(&transaction, &[], async |transaction| {
        let state = abort_restore(transaction, tag).await?;
        if state == RestoreState::Aborted {
            transaction.commit().await?;
        }
        Ok(state)
    })
    .await?;
    if state == RestoreState::Aborted {
        transaction = database.begin(Dialect::ReadsItsWrites);
        persevere(&transaction, &BARRIER, async |transaction| {
            let first = KeyRange::single(Bytes::new());
            transaction.guard_reads(&first)?;
            transaction.guard_writes(&first)?;
            transaction.commit().await
        })
        .await?;
    }
    Ok(state)
}
