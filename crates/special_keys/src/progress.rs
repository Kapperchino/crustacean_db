use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_backup::database::{Privilege, Row, Transaction};
use crustacean_core::{
    address::{Address, Origin},
    key::KeyRange,
};
use crustacean_management::{
    exclusion::{COMMANDED, Exclusion, Place, SERVERS, all_localities, all_servers, covers, logs},
    office::Office,
    staff::every,
};
use crustacean_runtime::fault::Fault;
use futures::try_join;

use crate::{
    draft::row_within,
    session::{Clerk, Session},
};

const WATCHER: &[Privilege] = &[
    Privilege::RawAccess,
    Privilege::FirstInLine,
    Privilege::LockAware,
];
const LIST: &[u8] = b"in_progress_exclusion/";

pub fn bare(address: &Address) -> String {
    Address {
        flags: 0,
        origin: Origin::Literal,
        ..*address
    }
    .to_string()
}

fn leaving(
    clerk: &impl Clerk,
    exclusions: &BTreeSet<Exclusion>,
    places: &[Place],
    listing: &[u8],
) -> Result<Vec<Address>, Fault> {
    let contact = clerk.contact(listing)?;
    let is_expelled = places
        .iter()
        .map(|place| Ok(clerk.residence(listing, &place.name)?.as_ref() == Some(&place.value)))
        .collect::<Result<Vec<_>, Fault>>()?
        .contains(&true);
    Ok([Some(contact.primary), contact.secondary]
        .into_iter()
        .flatten()
        .filter(|address| is_expelled || covers(exclusions, address))
        .collect())
}

pub async fn read(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    let (clerk, transaction) = (session.clerk(), session.transaction());
    WATCHER
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let (exclusions, localities) = try_join!(
        all_servers(clerk, &transaction),
        all_localities(clerk, &transaction)
    )?;
    let servers = KeyRange::starting_with(SERVERS.into());
    let listed = transaction.scan(&servers, clerk.limits().rows).await?;
    let places = localities
        .iter()
        .map(|locality| Place::from(locality.as_ref()))
        .collect::<Vec<_>>();
    let storing = every(clerk, listed)?
        .iter()
        .map(|(_, listing)| leaving(clerk, &exclusions, &places, listing))
        .collect::<Result<Vec<_>, Fault>>()?;
    let logging = logs(clerk, &transaction, &exclusions).await?;
    let names = storing
        .into_iter()
        .flatten()
        .chain(logging)
        .map(|address| bare(&address))
        .collect::<BTreeSet<_>>();
    Ok(names
        .iter()
        .map(|name| Bytes::from([COMMANDED, LIST, name.as_bytes()].concat()))
        .filter_map(|key| row_within(range, key, Bytes::new()))
        .collect())
}
