use bytes::Bytes;
use crustacean_backup::{
    database::{Attempt, Database, Dialect, Privilege, Transaction},
    wire::{Reader, Writer},
};
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    fault::Fault,
    host::Operation,
    last_first::{LastFirst, gathered},
};
use futures::{FutureExt, future::select_all};

use crate::{
    change::Revision,
    mode::{PREFIX, Settings},
    staff::{Staff, every},
    survey::Usual,
};

const REPLICAS: &[u8] = b"\xff\x02/datacenterReplicas/";

const PRESENT: u8 = 1;

const READER: &[Privilege] = &[
    Privilege::ReadSystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Layout {
    pub datacenters: Vec<Bytes>,
    pub usable_regions: i32,
    pub team_size: i32,
}

pub trait Surveyor: Staff + Clone + 'static {
    fn layout(&self, configuration: &[(Bytes, Bytes)]) -> Result<Layout, Fault>;
    fn revision(
        &self,
        configuration: &[(Bytes, Bytes)],
        changes: &Settings,
    ) -> Result<Option<Revision>, Fault>;
    fn usual(&self) -> Usual;
    fn attribute(&self, listing: &[u8], name: &[u8]) -> Result<Option<Bytes>, Fault>;
    fn restarted_wiggle(&self, stored: &[u8]) -> Result<Bytes, Fault>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Progress {
    Replicating,
    Replicated,
}

pub fn replicas_key(datacenter: &[u8]) -> Bytes {
    Writer::starting_with(REPLICAS)
        .bytes(&[PRESENT])
        .text(datacenter)
        .finish()
}

pub fn replicas(stored: &[u8]) -> Result<i32, Fault> {
    Reader::versioned(stored)?.i32()
}

async fn look(
    surveyor: &impl Surveyor,
    transaction: &impl Transaction,
    watches: &mut LastFirst<Operation<()>>,
) -> Result<Progress, Fault> {
    READER
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let range = KeyRange::starting_with(PREFIX.into());
    let rows = transaction.scan(&range, surveyor.limits().rows).await?;
    let layout = surveyor.layout(&every(surveyor, rows)?)?;
    let keys = layout
        .datacenters
        .iter()
        .map(|datacenter| replicas_key(datacenter))
        .collect::<Vec<_>>();
    let stored = gathered(keys.iter().map(|key| transaction.get(key))).await?;
    watches.clear();
    let lacking = keys
        .iter()
        .zip(stored)
        .map(|(key, stored)| {
            let count = stored.as_deref().map(replicas).transpose()?;
            Ok(count
                .is_none_or(|count| count < layout.team_size)
                .then_some(key))
        })
        .collect::<Result<Vec<_>, Fault>>()?;
    lacking
        .into_iter()
        .flatten()
        .for_each(|key| watches.push(transaction.watch(key)));
    let enough = layout.usable_regions == 1 && watches.len() < layout.datacenters.len();
    match watches.is_empty() || enough {
        true => Ok(Progress::Replicated),
        false => {
            transaction.commit().await?;
            select_all(watches.iter_mut())
                .map(|(first, ..)| first)
                .await?;
            transaction.reset()?;
            Ok(Progress::Replicating)
        }
    }
}

pub async fn await_replication(
    surveyor: impl Surveyor,
    database: impl Database,
) -> Result<(), Fault> {
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let mut watches = LastFirst::default();
    let mut progress = Progress::Replicating;
    while progress == Progress::Replicating {
        let looked = look(&surveyor, &transaction, &mut watches);
        progress = match Attempt::on(&transaction).settle(looked).await {
            Ok(progress) => progress,
            Err(fault) => {
                transaction.recover(fault).await?;
                Progress::Replicating
            }
        };
    }
    Ok(())
}
