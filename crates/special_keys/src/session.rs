use bytes::Bytes;
use crustacean_backup::database::{Database, Privilege, Row};
use crustacean_core::{address::Address, key::KeyRange};
use crustacean_management::{exclusion::Exclusion, quorum::Council};
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    draft::{Change, Draft},
    health::{Extent, Health},
    lineage::{Question, Sample},
    metrics::Shard,
    settings::{Named, Revision},
    workers::Reply,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum View {
    Merged,
    Stored,
}

pub type TransactionOf<S> = <<S as Session>::Database as Database>::Transaction;
pub type ConnectionOf<S> = <<S as Session>::Clerk as Council>::Connection;

pub trait Clerk: Council {
    fn without_configuration(&self) -> Self;
    fn nowhere(&self) -> Self::Connection;
    fn residence(&self, listing: &[u8], attribute: &[u8]) -> Result<Option<Bytes>, Fault>;
    fn enlist(
        &self,
        connection: Self::Connection,
        place: &[u8],
    ) -> Result<Option<Self::Connection>, Fault>;
    fn members(&self, connection: &Self::Connection) -> Vec<String>;
}

pub trait Session: Clone + 'static {
    type Database: Database;
    type Clerk: Clerk<Transaction = TransactionOf<Self>>;

    fn clerk(&self) -> &Self::Clerk;
    fn database(&self) -> Self::Database;
    fn transaction(&self) -> TransactionOf<Self>;
    fn claim(&self, privilege: Privilege) -> Result<(), Fault>;
    fn view(&self) -> View;
    fn drafts(&self, range: &KeyRange) -> Vec<Draft>;
    fn draft(&self, key: &[u8]) -> Option<Change>;
    fn complain(&self, refusal: &[u8]);
    fn connection(&self) -> ConnectionOf<Self>;
    fn status(&self) -> Operation<Bytes>;
    fn deems_safe(&self, servers: &[Exclusion]) -> Operation<bool>;
    fn shards(&self, range: &KeyRange) -> Operation<Vec<Shard>>;
    fn health(&self, extent: Extent) -> Operation<Option<Health>>;
    fn workers(&self) -> Operation<Vec<Row>>;
    fn knock(&self, listings: &[Bytes]) -> Operation<Vec<Reply>>;
    fn lineage(&self, question: Question) -> Operation<Vec<Sample>>;
    fn settings(&self) -> Vec<Named>;
    fn revise(&self, revision: &Revision) -> Result<(), Fault>;
    fn address(&self, text: &[u8]) -> Result<Address, Fault>;
}

pub fn claim_all(session: &impl Session, privileges: &[Privilege]) -> Result<(), Fault> {
    privileges
        .iter()
        .try_for_each(|privilege| session.claim(*privilege))
}
