use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Privilege {
    FirstInLine,
    SystemKeys,
    LockAware,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Dialect {
    Native,
    ReadsItsWrites,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub key: Bytes,
    pub value: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Rows {
    Complete(Vec<Row>),
    Limited(Vec<Row>),
}

impl Rows {
    pub fn complete(self) -> Result<Vec<Row>, Fault> {
        match self {
            Self::Complete(rows) => Ok(rows),
            Self::Limited(_) => Err(Fault::violated("a scan returns every row")),
        }
    }
}

impl From<Rows> for Vec<Row> {
    fn from(rows: Rows) -> Self {
        match rows {
            Rows::Complete(rows) | Rows::Limited(rows) => rows,
        }
    }
}

pub trait Database: Clone + 'static {
    type Transaction: Transaction;

    fn begin(&self, dialect: Dialect) -> Self::Transaction;
    fn discard_unbound(&self);
}

pub trait Transaction: Clone + 'static {
    fn claim(&self, privilege: Privilege) -> Result<(), Fault>;
    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>>;
    fn property(&self, key: &[u8]) -> Operation<Option<Bytes>>;
    fn scan(&self, range: &KeyRange, rows: usize) -> Operation<Rows>;
    fn read_version(&self) -> Operation<Version>;
    fn watch(&self, key: &[u8]) -> Operation<()>;
    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault>;
    fn add(&self, key: &[u8], amount: i64) -> Result<(), Fault>;
    fn clear(&self, range: &KeyRange) -> Result<(), Fault>;
    fn guard_reads(&self, range: &KeyRange) -> Result<(), Fault>;
    fn guard_writes(&self, range: &KeyRange) -> Result<(), Fault>;
    fn commit(&self) -> Operation<()>;
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn reset(&self) -> Result<(), Fault>;
}

pub async fn persevere<T, X: Transaction>(
    transaction: &X,
    privileges: &[Privilege],
    attempt: impl AsyncFn(&X) -> Result<T, Fault>,
) -> Result<T, Fault> {
    let outcome = async || {
        privileges
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        attempt(transaction).await
    };
    let mut latest = outcome().await;
    while let Err(fault) = latest {
        transaction.recover(fault).await?;
        latest = outcome().await;
    }
    latest
}
