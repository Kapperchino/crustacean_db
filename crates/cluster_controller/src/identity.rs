use crustacean_backup::{
    database::{Database, Dialect, Privilege, Transaction, persevere},
    uid::Uid,
    wire::{Reader, Writer},
};
use crustacean_core::system::CLUSTER_ID;
use crustacean_runtime::fault::Fault;

use crate::{
    records::{Connection, Records},
    refusal::Refusal,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Renown {
    Anonymous,
    Named,
}

pub trait NamingDesk: Records {
    fn durable(&self) -> Option<Uid>;
    fn renown(&self) -> Renown;
    fn announce(&self, cluster: Uid);
}

pub async fn settle_identity(desk: impl NamingDesk) -> Result<(), Fault> {
    let database = desk.database(Connection::Server);
    persevere(
        &database.begin(Dialect::ReadsItsWrites),
        &[Privilege::SystemKeys, Privilege::LockAware],
        async |transaction| {
            let cluster = identity(&desk, transaction).await?;
            match desk.renown() {
                Renown::Anonymous => desk.announce(cluster),
                Renown::Named => {}
            }
            Ok(())
        },
    )
    .await
}

async fn identity(desk: &impl NamingDesk, transaction: &impl Transaction) -> Result<Uid, Fault> {
    let durable = desk.durable();
    let stored = transaction.get(CLUSTER_ID).await?;
    let stored = stored.map(|stored| Uid::read(&mut Reader::versioned(&stored)?));
    match (stored.transpose()?, durable) {
        (Some(stored), Some(durable)) if stored != durable => Err(Refusal::contradiction(
            "the database has the cluster id that this process has on disk",
        ))?,
        (Some(known), _) | (None, Some(known)) => Ok(known),
        (None, None) => {
            let cluster = desk.unique_id();
            let value = cluster.write(Writer::default().u64(desk.protocol()));
            transaction.set(CLUSTER_ID, &value.finish())?;
            transaction.commit().await?;
            Ok(cluster)
        }
    }
}
