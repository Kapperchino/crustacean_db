use bytes::Bytes;
use crustacean_core::{key::KeyRange, selector::KeySelector, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation, priority::Priority};

use crate::{identity::Id, region_map::Rows};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Privilege {
    FirstInLine = 200,
    ChangeSystemKeys = 301,
    ReadSystemKeys = 302,
    ChangeLockedDatabase = 700,
    ReadLockedDatabase = 702,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Dialect {
    Native,
    ReadsItsWrites,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Blank {
    Transaction,
    Server,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Isolation {
    Serializable,
    Snapshot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Direction {
    Forward,
    Backward,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Selection {
    pub begin: KeySelector,
    pub end: KeySelector,
    pub rows: Option<i32>,
    pub bytes: Option<i32>,
    pub isolation: Isolation,
    pub direction: Direction,
}

pub trait Database: Clone + 'static {
    type Transaction: Transaction;

    fn begin(&self, dialect: Dialect) -> Self::Transaction;
    fn begin_untraced(&self, dialect: Dialect) -> Self::Transaction {
        self.begin(dialect)
    }
    fn spend(&self, blank: Blank);
}

pub trait Transaction: Clone + 'static {
    fn direct(&self) -> Self;
    fn claim(&self, privilege: Privilege);
    fn hurry(&self, priority: Priority);
    fn trace(&self, id: Id);
    fn get(&self, key: &Bytes) -> Operation<Option<Bytes>>;
    fn select(&self, selection: &Selection) -> Operation<Rows>;
    fn properties(&self, selection: &Selection) -> Operation<Rows> {
        self.select(selection)
    }
    fn read_version(&self) -> Operation<Version>;
    fn set(&self, key: &Bytes, value: &Bytes);
    fn clear(&self, range: &KeyRange);
    fn guard_reads(&self, range: &KeyRange);
    fn guard_writes(&self, range: &KeyRange);
    fn conflict_with_itself(&self);
    fn commit(&self) -> Operation<()>;
    fn committed_version(&self) -> Version;
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn reset(&self);
    fn watch(&self, key: &Bytes) -> Operation<()>;
}

enum Stage {
    Running,
    Settled,
}

pub struct Retrying<'a, X: Transaction> {
    transaction: &'a X,
    stage: Stage,
}

impl<'a, X: Transaction> Retrying<'a, X> {
    pub fn on(transaction: &'a X) -> Self {
        Self {
            transaction,
            stage: Stage::Running,
        }
    }

    pub async fn settle<T>(
        mut self,
        work: impl Future<Output = Result<T, Fault>>,
    ) -> Result<T, Fault> {
        let outcome = work.await;
        self.stage = Stage::Settled;
        outcome
    }
}

impl<X: Transaction> Drop for Retrying<'_, X> {
    fn drop(&mut self) {
        match self.stage {
            Stage::Running => drop(self.transaction.recover(Fault::CANCELLED)),
            Stage::Settled => {}
        }
    }
}

pub async fn persist<T: Transaction, R>(
    transaction: &T,
    mut attempt: impl AsyncFnMut(&T) -> Result<R, Fault>,
) -> Result<R, Fault> {
    let mut outcome = Retrying::on(transaction).settle(attempt(transaction)).await;
    while let Err(fault) = outcome {
        transaction.recover(fault).await?;
        outcome = Retrying::on(transaction).settle(attempt(transaction)).await;
    }
    outcome
}
