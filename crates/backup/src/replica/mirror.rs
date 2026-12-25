use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};

use crate::{
    database::{Database, Dialect, Privilege, Transaction},
    file::depot::{Keeper, Shop},
    task_bucket::workshop::TransactionOf,
};

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct ReplicaKnobs {
    pub range_seconds: f64,
    pub copy_seconds: f64,
    pub spin_seconds: f64,
    pub lock_bytes: i64,
    pub shard_tasks: i64,
    pub batch_bytes: i64,
    pub crowded_ranges: i64,
    pub overcrowded_ranges: i64,
    pub block_versions: i64,
    pub hashed_versions: i64,
    pub copied_block_versions: i64,
    pub copied_blocks: i64,
    pub extra_blocks: i64,
    pub prefetched_blocks: i64,
    pub read_ahead_bytes: i64,
    pub copy_tasks: i64,
    pub delay_versions: i64,
    pub versions_per_second: i64,
    pub row_limit: i64,
    pub highest_priority: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Crowding {
    Heeded,
    Ignored,
}

pub trait Mirror: Keeper {
    type Agent: 'static;

    fn knobs(&self) -> &ReplicaKnobs;
    fn source(&self) -> Self::Database;
    fn standard_ranges(&self) -> Vec<KeyRange>;
    fn crowding(&self) -> Crowding;
    fn meet_agent(&self) -> Self::Agent;
    fn name(&self, fault: Fault) -> String;
    fn widen(&self, transaction: &TransactionOf<Self>);
    fn note_error(
        &self,
        transaction: &TransactionOf<Self>,
        key: &Bytes,
        message: &str,
    ) -> Result<(), Fault>;
    fn compare_sites(&self, copy: &Self::Database, tag: &Bytes) -> Operation<()>;
}

pub fn read_source_version<M: Mirror>(
    shop: &Shop<M>,
) -> Result<Operation<crustacean_core::version::Version>, Fault> {
    let transaction = shop.depot.source().begin(Dialect::Native);
    transaction.claim(Privilege::LockAware)?;
    Ok(transaction.read_version())
}

pub async fn avoid_spinning<M: Mirror>(shop: &Shop<M>) -> Result<(), Fault> {
    let seconds = shop.depot.knobs().spin_seconds;
    shop.host().pause(seconds, Priority::DEFAULT_DELAY).await
}
