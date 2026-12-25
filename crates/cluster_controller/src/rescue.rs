use crustacean_backup::{
    actor::Actor,
    database::{Database, Dialect, Privilege, Transaction, persevere},
    uid::Uid,
    wire::Writer,
};
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{
    race::first,
    records::{Connection, Records},
};

const SELF_CONFLICT: &[u8] = b"\xff/SC/";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Destination {
    Here,
    Elsewhere,
}

pub trait RescueDesk: Records {
    fn appeal(&self) -> Operation<()>;
    fn acknowledge(&self);
    fn destination(&self) -> Destination;
    fn relocate(&self);
    fn force(&self);
    fn conclude(&self);
}

pub async fn answer_appeals(desk: impl RescueDesk, patience: f64) -> Result<(), Fault> {
    loop {
        desk.appeal().await?;
        desk.acknowledge();
        rescue(&desk, patience).await?;
        desk.host().report(Event::info(c"ForcedRecoveryFinish"));
        desk.conclude();
    }
}

async fn rescue<D: RescueDesk>(desk: &D, patience: f64) -> Result<(), Fault> {
    let transaction = desk.database(Connection::Server).begin(Dialect::Native);
    let mut probe = Actor::launch(probe(transaction, desk.clone()));
    let expiry = desk.host().pause(patience, Priority::DEFAULT_DELAY);
    first(&mut probe, expiry).await?;
    match probe.outcome() {
        Some(Ok(())) => Ok(()),
        Some(Err(_)) | None => {
            match desk.destination() {
                Destination::Elsewhere => desk.relocate(),
                Destination::Here => desk.force(),
            }
            probe.await
        }
    }
}

async fn probe(transaction: impl Transaction, records: impl Records) -> Result<(), Fault> {
    persevere(
        &transaction,
        &[Privilege::FirstInLine, Privilege::LockAware],
        async |transaction| {
            let conflict = KeyRange::single(self_conflict(records.unique_id()));
            transaction.guard_reads(&conflict)?;
            transaction.guard_writes(&conflict)?;
            transaction.commit().await
        },
    )
    .await
}

fn self_conflict(id: Uid) -> bytes::Bytes {
    id.write(Writer::starting_with(SELF_CONFLICT)).finish()
}
