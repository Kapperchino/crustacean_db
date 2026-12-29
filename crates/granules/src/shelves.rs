use std::cell::RefCell;

use bytes::Bytes;
use crustacean_backup::database::{
    Database, Dialect, Isolation, Privilege, Row, Rows, Selection, Transaction, persevere,
};
use crustacean_blob::{
    lineage::{GranuleId, Record},
    selection::{Purpose, Selection as Chosen, Shelf, Start},
};
use crustacean_core::{
    key::{KeyRange, successor},
    protocol::Direction,
    version::Version,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Site},
};

use crate::{
    records::{
        FORCE_PURGED, FileKey, Kind, StoredFile, decoded_history, decoded_history_key, history_of,
    },
    regions::{Portion, Regions},
};

const SMALL_PAGES: Site = Site {
    component: "BlobGranuleServerCommon",
    number: 1,
};
const PAGE: usize = 1000;
const SMALL_PAGE: usize = 2;
const PURGED: &[u8] = b"1";
const PAST_READER: &[Privilege] = &[
    Privilege::SystemKeys,
    Privilege::FirstInLine,
    Privilege::LockAware,
];

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Files {
    pub snapshots: Vec<StoredFile>,
    pub deltas: Vec<StoredFile>,
}

impl Files {
    pub fn latest_snapshot(&self) -> Result<&StoredFile, Fault> {
        self.snapshots
            .last()
            .ok_or_else(|| Fault::violated("a granule has a snapshot"))
    }

    pub fn first_snapshot(&self) -> Result<&StoredFile, Fault> {
        self.snapshots
            .first()
            .ok_or_else(|| Fault::violated("a granule has a snapshot"))
    }

    pub fn deltas_after(&self, version: Version) -> &[StoredFile] {
        let first = self
            .deltas
            .partition_point(|delta| delta.version <= version);
        &self.deltas[first..]
    }

    pub fn select(&self, start: Start, until: Version, purpose: Purpose) -> Result<Chosen, Fault> {
        let [snapshots, deltas] = [&self.snapshots, &self.deltas]
            .map(|files| files.iter().map(StoredFile::placed).collect::<Vec<_>>());
        Shelf::new(&snapshots, &deltas)
            .select(start, until, purpose)
            .map_err(Fault::genuine)
    }

    fn add(&mut self, kind: Kind, file: StoredFile) -> Result<(), Fault> {
        let shelf = match kind {
            Kind::Snapshot => &mut self.snapshots,
            Kind::Delta => &mut self.deltas,
        };
        match shelf.last().is_none_or(|last| last.version < file.version) {
            true => {
                shelf.push(file);
                Ok(())
            }
            false => Err(Fault::violated("granule files ascend")),
        }
    }
}

pub struct Listing {
    granule: GranuleId,
    remaining: RefCell<KeyRange>,
    files: RefCell<Files>,
}

impl Listing {
    pub fn new(granule: GranuleId) -> Self {
        Self {
            granule,
            remaining: RefCell::new(FileKey::all_of(granule)),
            files: RefCell::default(),
        }
    }

    pub fn finish(self) -> Files {
        self.files.into_inner()
    }

    fn file(&self, row: &Row) -> Result<(), Fault> {
        let key = FileKey::decoded(&row.key)?;
        match key.granule == self.granule {
            true => self
                .files
                .borrow_mut()
                .add(key.kind, StoredFile::decoded(key.version, &row.value)?),
            false => Err(Fault::violated("a granule lists its own files")),
        }
    }

    pub async fn read(
        &self,
        host: &impl Host,
        transaction: &impl Transaction,
    ) -> Result<(), Fault> {
        let mut limited = true;
        while limited {
            let rows = match host.misbehaves(SMALL_PAGES, Odds::Usual) {
                true => SMALL_PAGE,
                false => PAGE,
            };
            let remaining = self.remaining.borrow().clone();
            let page = transaction.scan(&remaining, rows).await?;
            limited = matches!(page, Rows::Limited(_));
            let page = page.every();
            page.iter().try_for_each(|row| self.file(row))?;
            if let (true, Some(last)) = (limited, page.last()) {
                self.remaining
                    .replace(remaining.since(&successor(&last.key)));
            }
        }
        Ok(())
    }
}

pub async fn files_of(
    host: &impl Host,
    transaction: &impl Transaction,
    granule: GranuleId,
) -> Result<Files, Fault> {
    let listing = Listing::new(granule);
    listing.read(host, transaction).await?;
    Ok(listing.finish())
}

pub async fn past_files<H: Host, D: Database>(
    host: H,
    database: D,
    granule: GranuleId,
) -> Result<Files, Fault> {
    let listing = Listing::new(granule);
    persevere(
        &database.begin(Dialect::Native),
        PAST_READER,
        async |transaction| listing.read(&host, transaction).await,
    )
    .await?;
    Ok(listing.finish())
}

pub async fn latest_history(
    transaction: &impl Transaction,
    range: &KeyRange,
) -> Result<Option<Record>, Fault> {
    let selection = Selection {
        rows: Some(1),
        direction: Direction::Reverse,
        isolation: Isolation::Serializable,
        ..Selection::from(&history_of(range)?)
    };
    let latest = transaction.select(&selection).await?.every();
    latest
        .first()
        .map(|row| {
            let born = decoded_history_key(&row.key)?;
            match born.range == *range {
                true => decoded_history(born, &row.value),
                false => Err(Fault::violated("a history entry belongs to its range")),
            }
        })
        .transpose()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Purging {
    Untouched,
    Partial,
    Complete,
}

pub async fn purging(transaction: &impl Transaction, range: &KeyRange) -> Result<Purging, Fault> {
    let portion = Portion {
        rows: 3,
        bytes: None,
    };
    let regions = Regions::read(transaction, FORCE_PURGED, range, portion).await?;
    let values: Vec<&Bytes> = regions
        .boundaries
        .iter()
        .map(|boundary| &boundary.value)
        .collect();
    match values[..] {
        [first, second, _, ..] if first == second => {
            Err(Fault::violated("purged ranges alternate"))
        }
        [_, _, _, ..] => Ok(Purging::Partial),
        [first, ..] if first == PURGED => Ok(Purging::Complete),
        [_, ..] => Ok(Purging::Untouched),
        [] => Err(Fault::violated("a range has a purge state")),
    }
}
