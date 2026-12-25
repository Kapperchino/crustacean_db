use std::rc::Rc;

use crustacean_core::{error::ErrorCode, key::KeyRange, selector::KeySelector, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Site},
    permits::{Permit, Permits},
    priority::Priority,
};

use crate::{
    channel::Channel,
    database::{Database, Dialect, Row, Rows, Selection, Transaction},
    file::depot::{ACCESS, Keeper},
};

const ROW_HEADER_BYTES: i64 = 24;
const EXPIRY_SECONDS: f64 = 6.0;
const SHORTENED: Site = Site {
    component: "BackupAgentBase",
    number: 3,
};

pub struct Chunk {
    pub rows: Vec<Row>,
    pub version: Version,
    pub extent: Extent,
}

impl Chunk {
    pub fn bytes(&self) -> i64 {
        self.rows
            .iter()
            .map(|row| ROW_HEADER_BYTES + (row.key.len() + row.value.len()) as i64)
            .sum()
    }
}

pub type Chunks = Channel<Result<Chunk, Fault>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    Announced,
    Silent,
}

pub struct Reading<D: Keeper> {
    pub depot: D,
    pub database: D::Database,
    pub permits: Rc<Permits<D::Host>>,
    pub chunks: Rc<Chunks>,
    pub range: KeyRange,
    pub ending: Ending,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Extent {
    Everything,
    Part,
}

impl<D: Keeper> Reading<D> {
    pub async fn run(self) -> Result<(), Fault> {
        let transaction = self.database.begin(Dialect::Native);
        let mut held = None;
        let mut selection = Selection::from(&self.range);
        let mut extent = Extent::Part;
        while let Extent::Part = extent {
            let read = self.read(&transaction, &mut held, &mut selection).await;
            extent = match read {
                Ok(extent) => extent,
                Err(fault) if fault.code == ErrorCode::TRANSACTION_TOO_OLD => {
                    transaction.renew()?;
                    Extent::Part
                }
                Err(fault) => {
                    transaction.recover(fault).await?;
                    Extent::Part
                }
            };
        }
        match self.ending {
            Ending::Announced => self
                .chunks
                .send(Err(Fault::genuine(ErrorCode::END_OF_STREAM))),
            Ending::Silent => {}
        }
        Ok(())
    }

    async fn read<T: Transaction>(
        &self,
        transaction: &T,
        held: &mut Option<Permit<D::Host>>,
        selection: &mut Selection,
    ) -> Result<Extent, Fault> {
        let limit = self.depot.read_limit();
        ACCESS
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        drop(held.take());
        let amount = i64::from(limit) + self.depot.row_bytes();
        let permit = self.permits.clone().take(amount, Priority::DEFAULT_YIELD);
        let permit = held.insert(permit.await?);
        selection.bytes = Some(limit);
        let (rows, extent) = match transaction.select(selection).await? {
            Rows::Complete(rows) => (rows, Extent::Everything),
            Rows::Limited(rows) => (rows, Extent::Part),
        };
        let (rows, extent) = self.shortened(rows, extent).await?;
        let last = rows.last().map(|row| row.key.clone());
        let chunk = Chunk {
            rows,
            version: transaction.read_version().await?,
            extent,
        };
        permit.leave(chunk.bytes())?;
        self.chunks.send(Ok(chunk));
        if let Some(last) = last {
            selection.begin = KeySelector::first_after(last);
        }
        Ok(extent)
    }

    async fn shortened(
        &self,
        mut rows: Vec<Row>,
        extent: Extent,
    ) -> Result<(Vec<Row>, Extent), Fault> {
        let host = self.depot.host();
        match rows.len() > 1 && host.misbehaves(SHORTENED, Odds::Usual) {
            false => Ok((rows, extent)),
            true => {
                rows.truncate(rows.len() / 2);
                if host.uniform() < 0.5 {
                    host.pause(EXPIRY_SECONDS, Priority::DEFAULT_DELAY).await?;
                }
                Ok((rows, Extent::Part))
            }
        }
    }
}
