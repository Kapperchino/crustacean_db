use crate::file::dispatch_logs::note_restorable;
use crate::file::snapshot::order_snapshot;
use std::{
    cell::{Cell, OnceCell},
    collections::BTreeMap,
    ops::Bound,
};

use bytes::Bytes;
use crustacean_core::{
    key::{KeyRange, successor},
    version::Version,
};
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Odds, Site},
};

use crate::{
    database::{Database, Dialect, Transaction, persevere},
    file::{
        depot::{
            ACCESS, Archive, Completion, Depot, Encryption, Errand, KeyMap, Manifest, Shop, Trade,
        },
        records::{BackupRecords, Interval, Slice},
        schema::{Page, Parameter},
        status::BackupState,
    },
    task_bucket::{milestone::Milestone, task::Priority, workshop::TransactionOf},
    trace::unsigned,
};

pub const TRADE: Trade = Trade {
    name: "file_backup_write_snapshot_manifest_5.2",
    version: 1,
};
const END: Parameter<Version> = Parameter::named("endVersion");
const SMALL_PAGES: Site = Site {
    component: "FileBackupAgent",
    number: 1,
};
const PAGE_ROWS: usize = 1_000_000;

pub async fn order_manifest<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    records: &BackupRecords,
    completion: Completion,
    after: Milestone,
) -> Result<Bytes, Fault> {
    let errand = Errand {
        priority: Priority(1),
        after: Some(after),
        ..Errand::new(TRADE, &records.0, completion)
    };
    shop.send(transaction, errand).await
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cover {
    pub files: Vec<Bytes>,
    pub ranges: Vec<KeyRange>,
    pub bytes: i64,
    pub oldest: Version,
    pub newest: Version,
}

impl Cover {
    pub fn of(slices: &BTreeMap<Bytes, Slice>) -> Result<Self, Fault> {
        let mut cover = Self {
            files: Vec::new(),
            ranges: Vec::new(),
            bytes: 0,
            oldest: Version(i64::MAX),
            newest: Version(0),
        };
        let mut next = slices.last_key_value();
        while let Some((end, slice)) = next {
            cover.files.push(slice.file.clone());
            cover
                .ranges
                .push(KeyRange::new(slice.begin.clone(), end.clone()).map_err(Fault::genuine)?);
            cover.bytes += slice.bytes;
            cover.oldest = cover.oldest.min(slice.version);
            cover.newest = cover.newest.max(slice.version);
            let before = (Bound::Unbounded, Bound::Included(&slice.begin));
            next = slices.range::<Bytes, _>(before).next_back();
        }
        Ok(cover)
    }
}

pub async fn execute<D: Depot>(
    shop: Shop<D>,
    database: D::Database,
    task: D::Task,
) -> Result<(), Fault> {
    let records = BackupRecords::of_task(&task)?;
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let rows = match shop.host().misbehaves(SMALL_PAGES, Odds::Usual) {
        true => 1,
        false => PAGE_ROWS,
    };
    let mut slices = BTreeMap::new();
    let archive = OnceCell::new();
    let mut rest = Some(records.range_files().key(&Bytes::new()));
    let encryption = Cell::new(Encryption::Off);
    while let Some(begin) = rest {
        let range = records.range_files().range().since(&begin);
        let page = persevere(&transaction, &ACCESS, async |transaction| {
            shop.keep_running(transaction, &task).await?;
            encryption.set(shop.depot.configuration(&database).await?.encryption);
            shop.open_archive(&archive, transaction, &records).await?;
            records.range_files().page(transaction, &range, rows).await
        })
        .await?;
        rest = match &page {
            Page::Last(_) => None,
            Page::Partial(entries) => {
                transaction.reset()?;
                entries
                    .last()
                    .map(|entry| records.range_files().key(&successor(&entry.key)))
            }
        };
        page.into_entries().into_iter().for_each(|entry| {
            slices.entry(entry.key).or_insert(entry.value);
        });
    }
    let cover = Cover::of(&slices)?;
    END.set(&task, &cover.newest);
    let manifest = Manifest {
        files: cover.files,
        ranges: cover.ranges,
        bytes: cover.bytes,
        key_map: match encryption.get() {
            Encryption::Off => KeyMap::Included,
            Encryption::ClusterAware | Encryption::DomainAware => KeyMap::Omitted,
        },
    };
    let archive = archive
        .into_inner()
        .ok_or_else(|| Fault::violated("the container was opened"))?;
    archive.conclude_snapshot(&manifest).await?;
    shop.host().report(
        unsigned(Severity::Info, c"FileBackupWroteSnapshotManifest")
            .detail(c"BackupUID", records.job())
            .detail(c"BeginVersion", cover.oldest.0)
            .detail(c"EndVersion", cover.newest.0)
            .detail(c"TotalBytes", cover.bytes),
    );
    Ok(())
}

pub async fn finish<D: Depot>(
    shop: Shop<D>,
    transaction: TransactionOf<D>,
    task: D::Task,
) -> Result<(), Fault> {
    let database = shop.depot.database_of(&transaction);
    shop.check_version(&database, &task, TRADE).await?;
    let records = BackupRecords::of_task(&task)?;
    let end = END.demand(&task)?;
    records.latest_snapshot_end().set(&transaction, &end)?;
    let (stops, state, restorable, first, tag) = futures::try_join!(
        records.stops_when_done().demand(&transaction),
        records.state().demand(&transaction),
        records.latest_restorable(&transaction),
        records.first_snapshot_end().get(&transaction),
        records.tag().get(&transaction),
    )?;
    note_restorable(&shop, &transaction, tag, restorable)?;
    if first.is_none() {
        let end = END.demand(&task)?;
        records.first_snapshot_end().set(&transaction, &end)?;
    }
    if restorable.is_some() && state != BackupState::Differential {
        records
            .state()
            .set(&transaction, &BackupState::Differential)?;
    }
    let done = shop.done(&task);
    match stops {
        true => shop.reach(done, &transaction).await?,
        false => {
            let completion = Completion::Signalling(done.key().clone());
            futures::try_join!(
                records.begin_snapshot(&transaction, shop.knobs(), Interval::Usual),
                order_snapshot(&shop, &transaction, &records, completion, None, None),
            )?;
        }
    }
    shop.finish(&transaction, &task)
}
