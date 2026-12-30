use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Transaction, transact};
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_native_database::{database::NativeDatabase, listing::server};
use crustacean_native_network::service::Remote;
use crustacean_wire::{
    address::RequestStream,
    interface::storage::StorageServerInterface,
    reply::{ReplyPromise, Request},
};

pub type Servers = BTreeMap<u16, StorageServerInterface>;

pub async fn servers(database: &NativeDatabase) -> Servers {
    let listed = KeyRange::starting_with(Bytes::from_static(b"\xff/serverList/"));
    let listed = transact(database, async |transaction| {
        transaction.claim(Privilege::ReadSystemKeys)?;
        Ok(transaction.scan(&listed, 100).await?.every())
    });
    let station = database.network().station();
    let listed = listed.await.unwrap();
    let servers = listed.iter().map(|row| server(&row.value).unwrap());
    servers
        .map(|server| {
            let place = station.place(&server.get_value);
            (place.contact.primary.port, server)
        })
        .collect()
}

pub async fn ask<Q: Request + 'static>(
    database: &NativeDatabase,
    door: &RequestStream,
    draft: impl Fn(ReplyPromise<Q::Reply>) -> Q,
) -> Result<Q::Reply, ErrorCode>
where
    Q::Reply: Clone + 'static,
{
    let network = database.network();
    let remote = Remote::<Q>::at(network, network.station().place(door));
    remote.ask(draft).await.map_err(|fault| fault.code)
}
