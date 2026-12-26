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
    file::{depot::ACCESS, logs::LOG_PREFIX, reading::Extent},
    wire::Reader,
};

const ROW_HEADER_BYTES: i64 = 24;
const EXPIRY_SECONDS: f64 = 6.0;
const DESTINATION_AND_HASH_BYTES: usize = 17;
const SHORTENED: Site = Site {
    component: "BackupAgentBase",
    number: 4,
};

pub fn log_version(key: &[u8]) -> Result<Version, Fault> {
    let version = &key[LOG_PREFIX.len() + DESTINATION_AND_HASH_BYTES..];
    Reader::new(version)
        .array()
        .map(i64::from_be_bytes)
        .map(Version)
}

pub fn row_bytes(rows: &[Row]) -> i64 {
    rows.iter()
        .map(|row| ROW_HEADER_BYTES + (row.key.len() + row.value.len()) as i64)
        .sum()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Group {
    pub version: Version,
    pub rows: Vec<Row>,
}

impl Group {
    pub fn bytes(&self) -> i64 {
        row_bytes(&self.rows)
    }
}

pub type Groups = Channel<Result<Group, Fault>>;

pub trait Origin: Clone + 'static {
    type Host: Host;
    type Database: Database;

    fn host(&self) -> &Self::Host;
    fn read_limit(&self) -> i32;
}

pub struct GroupedReading<K: Origin> {
    pub keeper: K,
    pub database: K::Database,
    pub permits: Rc<Permits<K::Host>>,
    pub groups: Rc<Groups>,
    pub range: KeyRange,
}

struct Progress<H: Host> {
    selection: Selection,
    pending: Option<Group>,
    sent: Option<Version>,
    held: Option<Permit<H>>,
}

impl<K: Origin> GroupedReading<K> {
    pub async fn run(self) -> Result<(), Fault> {
        let transaction = self.database.begin(Dialect::Native);
        let mut progress = Progress {
            selection: Selection::from(&self.range),
            pending: None,
            sent: None,
            held: None,
        };
        let mut extent = Extent::Part;
        while extent == Extent::Part {
            let read = self.read(&transaction, &mut progress).await;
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
        self.groups
            .send(Err(Fault::genuine(ErrorCode::END_OF_STREAM)));
        Ok(())
    }

    async fn read<T: Transaction>(
        &self,
        transaction: &T,
        progress: &mut Progress<K::Host>,
    ) -> Result<Extent, Fault> {
        progress.selection.bytes = Some(self.keeper.read_limit());
        ACCESS
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        let (rows, extent) = match transaction.select(&progress.selection).await? {
            Rows::Complete(rows) => (rows, Extent::Everything),
            Rows::Limited(rows) => (rows, Extent::Part),
        };
        let (rows, extent) = self.shortened(rows, extent).await?;
        drop(progress.held.take());
        let amount = row_bytes(&rows) + progress.pending.as_ref().map_or(0, Group::bytes);
        let permit = self.permits.clone().take(amount, Priority::DEFAULT_YIELD);
        progress.held = Some(permit.await?);
        let last = rows.last().map(|row| row.key.clone());
        rows.into_iter()
            .try_for_each(|row| self.gather(progress, row))?;
        match (extent, last) {
            (Extent::Everything, _) => self.send_pending(progress)?,
            (Extent::Part, Some(last)) => {
                progress.selection.begin = KeySelector::first_after(last);
            }
            (Extent::Part, None) => {}
        }
        Ok(extent)
    }

    fn gather(&self, progress: &mut Progress<K::Host>, row: Row) -> Result<(), Fault> {
        let version = log_version(&row.key)?;
        match &mut progress.pending {
            _ if progress.sent == Some(version) => Ok(()),
            Some(group) if group.version == version => {
                group.rows.push(row);
                Ok(())
            }
            _ => {
                self.send_pending(progress)?;
                progress.pending = Some(Group {
                    version,
                    rows: vec![row],
                });
                Ok(())
            }
        }
    }

    fn send_pending(&self, progress: &mut Progress<K::Host>) -> Result<(), Fault> {
        match progress.pending.take() {
            None => Ok(()),
            Some(group) => {
                progress.sent = Some(group.version);
                progress
                    .held
                    .iter_mut()
                    .try_for_each(|permit| permit.leave(group.bytes()))?;
                self.groups.send(Ok(group));
                Ok(())
            }
        }
    }

    async fn shortened(
        &self,
        mut rows: Vec<Row>,
        extent: Extent,
    ) -> Result<(Vec<Row>, Extent), Fault> {
        let host = self.keeper.host();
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
