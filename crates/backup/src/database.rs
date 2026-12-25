use bytes::Bytes;
use crustacean_core::{
    key::KeyRange, protocol::Direction, selector::KeySelector, version::Version,
};
use crustacean_runtime::{fault::Fault, host::Operation};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Privilege {
    FirstInLine,
    SystemKeys,
    LockAware,
    ReadSystemKeys,
    ReadLockAware,
    Background,
    FirstProxy,
    UnguardedNextWrite,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Isolation {
    Serializable,
    Snapshot,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Selection {
    pub begin: KeySelector,
    pub end: KeySelector,
    pub rows: Option<i32>,
    pub bytes: Option<i32>,
    pub least_rows: i32,
    pub isolation: Isolation,
    pub direction: Direction,
}

impl From<&KeyRange> for Selection {
    fn from(range: &KeyRange) -> Self {
        let [begin, end] =
            [range.begin(), range.end()].map(|key| KeySelector::first_at_or_after(key.clone()));
        Self {
            begin,
            end,
            rows: None,
            bytes: None,
            least_rows: 1,
            isolation: Isolation::Serializable,
            direction: Direction::Forward,
        }
    }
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
    fn discard_unbound(&self, dialect: Dialect);
}

pub trait Transaction: Clone + 'static {
    fn claim(&self, privilege: Privilege) -> Result<(), Fault>;
    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>>;
    fn property(&self, key: &[u8]) -> Operation<Option<Bytes>>;
    fn glance(&self, key: &[u8]) -> Operation<Option<Bytes>>;
    fn scan(&self, range: &KeyRange, rows: usize) -> Operation<Rows>;
    fn properties(&self, range: &KeyRange, rows: usize) -> Operation<Rows> {
        self.scan(range, rows)
    }
    fn select(&self, selection: &Selection) -> Operation<Rows>;
    fn resolve(&self, selector: &KeySelector, isolation: Isolation) -> Operation<Bytes>;
    fn read_version(&self) -> Operation<Version>;
    fn watch(&self, key: &[u8]) -> Operation<()>;
    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault>;
    fn add(&self, key: &[u8], amount: i64) -> Result<(), Fault>;
    fn stamp(&self, key: &[u8], value: &[u8]) -> Result<(), Fault>;
    fn clear(&self, range: &KeyRange) -> Result<(), Fault>;
    fn guard_reads(&self, range: &KeyRange) -> Result<(), Fault>;
    fn guard_writes(&self, range: &KeyRange) -> Result<(), Fault>;
    fn commit(&self) -> Operation<()>;
    fn committed_version(&self) -> Version;
    fn recover(&self, fault: Fault) -> Operation<()>;
    fn reset(&self) -> Result<(), Fault>;
    fn renew(&self) -> Result<(), Fault>;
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

pub async fn transact<T, D: Database>(
    database: &D,
    work: impl AsyncFn(&D::Transaction) -> Result<T, Fault>,
) -> Result<T, Fault> {
    persevere(
        &database.begin(Dialect::ReadsItsWrites),
        &[],
        async |transaction| {
            let done = work(transaction).await?;
            transaction.commit().await?;
            Ok(done)
        },
    )
    .await
}
