use bytes::Bytes;
use crustacean_backup::{database::Transaction, uid::Uid};
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;

use crate::{
    commands::attempts::attempt_or_explain,
    desk::{Desk, Verdict},
};

const LOCK: &[u8] = b"\xff\xff/management/db_locked";

pub async fn lock<D: Desk>(desk: &D, words: &[Bytes]) -> Result<Verdict, Fault> {
    match words {
        [_] => {
            let id = desk.unique_id().to_string();
            desk.tell(&format!("Locking database with lockUID: {id}\n"));
            attempt_or_explain(desk, "\n", async |transaction| {
                transaction.set(LOCK, id.as_bytes())?;
                transaction.commit().await?;
                desk.tell("Database locked.\n");
                Ok(Verdict::Done)
            })
            .await
        }
        _ => Ok(Verdict::Misused),
    }
}

pub async fn unlock<D: Desk>(desk: &D, id: Uid) -> Result<Verdict, Fault> {
    attempt_or_explain(desk, "\n", async |transaction| {
        let owner = transaction.property(LOCK).await?;
        match owner.map(|owner| Uid::parse(&owner) == Some(id)) {
            None => Ok(Verdict::Done),
            Some(false) => {
                desk.tell(
                    "Unable to unlock database. Make sure to unlock with the correct lock UID.\n",
                );
                Ok(Verdict::Failed)
            }
            Some(true) => {
                transaction.clear(&KeyRange::single(LOCK.into()))?;
                transaction.commit().await?;
                desk.tell("Database unlocked.\n");
                Ok(Verdict::Done)
            }
        }
    })
    .await
}
