use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction};
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;

use crate::{
    desk::{Desk, Verdict},
    session::Extent,
};

const SUSPENDED: &[u8] = b"\xff\xff/management/consistency_check_suspended";

async fn show<D: Desk>(desk: &D, transaction: &D::Transaction) -> Result<Verdict, Fault> {
    let suspended = transaction.property(SUSPENDED).await?;
    let state = suspended.map_or("on", |_| "off");
    desk.tell(&format!("ConsistencyCheck is {state}\n"));
    Ok(Verdict::Done)
}

async fn keep(transaction: &impl Transaction, extent: Extent) -> Result<Verdict, Fault> {
    match extent {
        Extent::Single => transaction.commit().await?,
        Extent::Open => {}
    }
    Ok(Verdict::Done)
}

pub async fn run<D: Desk>(
    desk: &D,
    transaction: &D::Transaction,
    extent: Extent,
    words: &[Bytes],
) -> Result<Verdict, Fault> {
    transaction.claim(Privilege::SpecialWrites)?;
    match words {
        [_] => show(desk, transaction).await,
        [_, state] if state == "off" => {
            transaction.set(SUSPENDED, b"")?;
            keep(transaction, extent).await
        }
        [_, state] if state == "on" => {
            transaction.clear(&KeyRange::single(SUSPENDED.into()))?;
            keep(transaction, extent).await
        }
        _ => Ok(Verdict::Misused),
    }
}
