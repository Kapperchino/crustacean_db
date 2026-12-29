use std::cell::RefCell;

use bytes::Bytes;
use crustacean_runtime::{
    assertion::asserting,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promise,
};

use crate::{
    assembly::{Assembly, Part, Place, Progress},
    proxy::Proxy,
    system::{DATABASE_LOCKED, METADATA_VERSION, SHARDS},
    world::{Row, StateStore},
};

#[derive(Default)]
pub struct Restoration {
    assembly: RefCell<Assembly>,
    finished: Promise<()>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Readiness {
    Unready,
    Ready,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DatabaseLock {
    Open,
    Locked,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Restored {
    pub lock: DatabaseLock,
    pub metadata_version: Option<Bytes>,
}

impl Restored {
    fn read(store: &impl StateStore) -> Self {
        let owner = store.get(DATABASE_LOCKED).filter(|owner| !owner.is_empty());
        Self {
            lock: owner.map_or(DatabaseLock::Open, |_| DatabaseLock::Locked),
            metadata_version: store.get(METADATA_VERSION),
        }
    }
}

pub trait StatePart: 'static {
    fn sequence(&self) -> i64;
    fn place(&self) -> Place;
}

pub trait StateDesk: Proxy {
    type Part: StatePart;

    fn readiness(&self) -> Readiness;
    fn keep(&self, part: &Self::Part);
    fn pass_on(&self, part: Self::Part);
    fn system_ciphers(&self) -> Option<Operation<()>>;
    fn rows_from(&self, begin: &[u8]) -> Vec<Row>;
    fn restore(&self, rows: &[Row]) -> Result<(), Fault>;
    fn restored(&self, restored: Restored);
}

async fn give_way(host: &impl Host) -> Result<(), Fault> {
    match host.give_way(Priority::DEFAULT_YIELD) {
        Some(turn) => turn.await,
        None => Ok(()),
    }
}

async fn next_rows<P: StateDesk>(proxy: &P, begin: &[u8]) -> Result<Vec<Row>, Fault> {
    give_way(proxy.host()).await?;
    Ok(proxy.rows_from(begin))
}

pub fn shards_first(rows: Vec<Row>) -> Vec<Row> {
    let (shards, others): (Vec<_>, _) = rows
        .into_iter()
        .partition(|row| row.key.starts_with(SHARDS.prefix()));
    [shards, others].concat()
}

async fn restore<P: StateDesk>(proxy: &P) -> Result<(), Fault> {
    if let Some(ciphers) = proxy.system_ciphers() {
        ciphers.await?;
    }
    let mut rows = next_rows(proxy, &[]).await?;
    while let Some(last) = rows.last() {
        let begin = [&last.key, &b"\0"[..]].concat();
        proxy.restore(&shards_first(rows))?;
        rows = next_rows(proxy, &begin).await?;
    }
    proxy.restored(Restored::read(&proxy.store()));
    Ok(())
}

pub async fn receive_state<P: StateDesk>(proxy: P, part: P::Part) -> Result<(), Fault> {
    let Restoration { assembly, finished } = &proxy.books().restoration;
    let kind = assembly.borrow_mut().receive(part.sequence(), part.place());
    match kind {
        Part::Repeated(Progress::Partial) => {}
        Part::Repeated(Progress::Whole) => finished.promised().await?,
        Part::New(progress) => {
            match proxy.readiness() {
                Readiness::Unready => Ok(()),
                Readiness::Ready => Err(Fault::violated(
                    "no transaction is resolved before the state is restored",
                )),
            }?;
            proxy.keep(&part);
            match progress {
                Progress::Partial => {}
                Progress::Whole => {
                    let outcome = asserting(restore(&proxy)).await;
                    finished.settle(outcome);
                    outcome?;
                }
            }
        }
    }
    proxy.pass_on(part);
    give_way(proxy.host()).await
}
