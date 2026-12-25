use std::{
    cell::{Cell, RefCell},
    ops::Range,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    version::Version,
};
use crustacean_runtime::{
    event::{Repetition, Severity},
    fault::Fault,
    host::{Host, Odds, Site},
    permits::Permits,
};

use crate::{
    actor::Actor,
    database::{Database, Dialect, Row, Transaction, persevere, transact},
    file::encrypted::{Domains, EncryptedBlocks},
    file::{
        depot::{
            ACCESS, Archive, Completion, Depot, Encryption, Errand, FileOf, RangeFileName,
            SCHEDULED_AT, Shop, Trade,
        },
        reading::{Chunk, Chunks, Ending, Reading},
        records::{BackupRecords, Slice},
        schema::Parameter,
        snapshot::shard_boundaries,
        writing::{RangeBlocks, RangeWriter},
    },
    services::LogFile,
    task_bucket::{
        bucket::Parameters,
        milestone::Milestone,
        task::{Priority, Task},
        workshop::TransactionOf,
    },
    trace::{Printable, unsigned},
};

pub const TRADE: Trade = Trade {
    name: "file_backup_write_range_5.2",
    version: 1,
};
const BEGIN: Parameter<Bytes> = Parameter::named("beginKey");
const END: Parameter<Bytes> = Parameter::named("endKey");
const SPLITS: Parameter<bool> = Parameter::named("addBackupRangeTasks");
const PADDED_END: Site = Site {
    component: "FileBackupAgent",
    number: 4,
};
const ODD_BLOCK: Site = Site {
    component: "FileBackupAgent",
    number: 5,
};
const ODD_BLOCK_BYTES: Range<i64> = 250_000..4_000_000;

pub struct RangeOrder {
    pub priority: Priority,
    pub range: KeyRange,
    pub completion: Completion,
    pub at: Option<Version>,
}

pub fn begin_range_order<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    records: &BackupRecords,
    order: RangeOrder,
) -> Actor<Bytes> {
    let (shop, transaction) = (shop.clone(), transaction.clone());
    let records = records.clone();
    Actor::launch(async move {
        let settings = [
            BEGIN.to(order.range.begin()),
            END.to(order.range.end()),
            SPLITS.to(&false),
        ];
        let errand = Errand {
            priority: order.priority,
            settings: settings
                .into_iter()
                .chain(order.at.map(|at| SCHEDULED_AT.to(&at)))
                .collect(),
            ..Errand::new(TRADE, &records.0, order.completion)
        };
        shop.send(&transaction, errand).await
    })
}

fn described<D: Depot>(
    shop: &Shop<D>,
    task: &D::Task,
    kind: &'static std::ffi::CStr,
) -> Result<(), Fault> {
    let [begin, end] = [BEGIN.demand(task)?, END.demand(task)?];
    shop.host().report(
        unsigned(Severity::Info, kind)
            .repeated(Repetition::OncePerMinute)
            .detail(c"BackupUID", BackupRecords::of_task(task)?.job())
            .detail(c"BeginKey", Printable(&begin).to_string())
            .detail(c"EndKey", Printable(&end).to_string())
            .detail(c"TaskKey", Printable(&task.key()).to_string()),
    );
    Ok(())
}

pub async fn execute<D: Depot>(
    shop: Shop<D>,
    database: D::Database,
    task: D::Task,
) -> Result<(), Fault> {
    let permits = Permits::new(shop.host().clone(), shop.knobs().lock_bytes);
    shop.check_version(&database, &task, TRADE).await?;
    let [begin, end] = [BEGIN.demand(&task)?, END.demand(&task)?];
    described(&shop, &task, c"FileBackupRangeStart")?;
    match begin == end {
        true => Ok(()),
        false => {
            let boundaries = transact(&database, async |transaction| {
                shard_boundaries(transaction, &begin, &end, 1).await
            })
            .await?;
            match boundaries.is_empty() {
                false => {
                    SPLITS.set(&task, &true);
                    Ok(())
                }
                true => copy(shop, database, task, permits, begin, end).await,
            }
        }
    }
}

async fn copy<D: Depot>(
    shop: Shop<D>,
    database: D::Database,
    task: D::Task,
    permits: Rc<Permits<D::Host>>,
    begin: Bytes,
    end: Bytes,
) -> Result<(), Fault> {
    let chunks = Rc::new(Chunks::default());
    let reading = Reading {
        depot: shop.depot.clone(),
        database: database.clone(),
        permits: permits.clone(),
        chunks: chunks.clone(),
        range: KeyRange::new(begin.clone(), end.clone()).map_err(Fault::genuine)?,
        ending: Ending::Announced,
    };
    let _reader = Actor::launch(reading.run());
    let records = BackupRecords::of_task(&task)?;
    let encryption = shop.depot.configuration(&database).await?.encryption;
    let tenants = match encryption {
        Encryption::DomainAware => Some(shop.depot.tenants(&database).await?),
        Encryption::Off | Encryption::ClusterAware => None,
    };
    let described = transact(&database, async |transaction| {
        ACCESS
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        transaction.property(&records.container()).await
    })
    .await?;
    match described {
        None => Ok(()),
        Some(described) => {
            let copying = Copying {
                archive: shop.depot.archive(&described)?,
                shop,
                database,
                task,
                records,
                tenants,
                encryption: Cell::new(encryption),
                opening: RefCell::new(None),
                end,
            };
            copying.run(&permits, &chunks, begin).await
        }
    }
}

struct Copying<D: Depot> {
    shop: Shop<D>,
    archive: D::Archive,
    database: D::Database,
    task: D::Task,
    records: BackupRecords,
    tenants: Option<D::Tenants>,
    encryption: Cell<Encryption>,
    opening: RefCell<Option<TransactionOf<D>>>,
    end: Bytes,
}

struct Draft<D: Depot> {
    file: FileOf<D>,
    writer: RangeWriter<FileOf<D>, D::Vault, D::Tenants>,
    version: Version,
    keys: usize,
}

#[derive(Clone, Copy)]
enum Use {
    Listed,
    Superseded,
}

struct Beginning {
    snapshot: Version,
    files: i64,
    encryption: Encryption,
}

impl<D: Depot> Copying<D> {
    async fn run(
        self,
        permits: &Permits<D::Host>,
        chunks: &Chunks,
        mut begin: Bytes,
    ) -> Result<(), Fault> {
        let mut draft: Option<Draft<D>> = None;
        let mut last = Bytes::new();
        let mut next = received(permits, chunks).await?;
        while let Some(chunk) = next {
            let is_other = draft
                .as_ref()
                .is_none_or(|draft| draft.version != chunk.version);
            if is_other {
                if let Some(finished) = draft.take() {
                    let reached = successor(&last);
                    self.conclude(finished, &begin, &reached).await?;
                    begin = reached;
                }
                draft = Some(self.start(chunk.version, &begin).await?);
            }
            let current = draft
                .as_mut()
                .ok_or_else(|| Fault::violated("a range file is open"))?;
            current.write(&chunk.rows).await?;
            last = chunk.rows.last().map_or(last, |row| row.key.clone());
            next = received(permits, chunks).await?;
        }
        match draft {
            None => Ok(()),
            Some(finished) => self.conclude(finished, &begin, &self.end).await,
        }
    }

    async fn start(&self, version: Version, begin: &Bytes) -> Result<Draft<D>, Fault> {
        let shop = &self.shop;
        let block_bytes = match shop.host().misbehaves(ODD_BLOCK, Odds::Usual) {
            true => shop.host().between(ODD_BLOCK_BYTES),
            false => shop.knobs().range_file_block_bytes,
        };
        let records = &self.records;
        let transaction = self.database.begin(Dialect::ReadsItsWrites);
        self.opening.replace(Some(transaction.clone()));
        let beginning = persevere(&transaction, &ACCESS, async |transaction| {
            let ((), snapshot, encrypts, files) = futures::try_join!(
                shop.keep_running(transaction, &self.task),
                records.snapshot_begin().demand(transaction),
                records.encrypts_snapshots().get(transaction),
                records.range_file_count().get(transaction),
            )?;
            Ok(Beginning {
                snapshot,
                files: files.unwrap_or(0),
                encryption: match encrypts {
                    Some(true) => self.encryption.get(),
                    _ => Encryption::Off,
                },
            })
        })
        .await?;
        let name = RangeFileName {
            snapshot_begin: beginning.snapshot,
            files_before: beginning.files,
            version,
            block_bytes,
        };
        let file = self.archive.create_range(name).await?;
        self.encryption.set(beginning.encryption);
        shop.host()
            .mention(unsigned(Severity::Debug, c"EncryptionMode"), |event| {
                event.detail(c"EncryptMode", beginning.encryption.text())
            });
        let mut writer = match beginning.encryption {
            Encryption::Off => RangeWriter::Plain(RangeBlocks::new(file.clone(), block_bytes)),
            encryption => RangeWriter::Sealed(EncryptedBlocks::new(
                file.clone(),
                shop.depot.vault(&self.database),
                Domains {
                    encryption,
                    tenants: self.tenants.clone(),
                },
                block_bytes,
            )),
        };
        writer.write_key(begin).await?;
        Ok(Draft {
            file,
            writer,
            version,
            keys: 0,
        })
    }

    async fn conclude(&self, mut draft: Draft<D>, begin: &Bytes, end: &Bytes) -> Result<(), Fault> {
        draft.writer.write_key(end).await?;
        if self.shop.host().misbehaves(PADDED_END, Odds::Usual) {
            draft.writer.pad().await?;
        }
        draft.writer.finish().await?;
        let slice = Slice {
            begin: begin.clone(),
            version: draft.version,
            file: draft.file.name().into(),
            bytes: 0,
        };
        let used = self.list(&draft.file, slice, end).await?;
        self.shop.host().report(
            unsigned(Severity::Info, c"FileBackupWroteRangeFile")
                .repeated(Repetition::OncePerMinute)
                .detail(c"BackupUID", self.records.job())
                .detail(c"Size", draft.file.size())
                .detail(c"Keys", draft.keys)
                .detail(c"ReadVersion", draft.version.0)
                .detail(c"BeginKey", Printable(begin).to_string())
                .detail(c"EndKey", Printable(end).to_string())
                .detail(c"AddedFileToMap", i64::from(matches!(used, Use::Listed))),
        );
        Ok(())
    }

    async fn list(&self, file: &FileOf<D>, slice: Slice, end: &Bytes) -> Result<Use, Fault> {
        file.finish().await?;
        match slice.begin == *end {
            true => Ok(Use::Superseded),
            false => {
                let transaction = self.database.begin(Dialect::ReadsItsWrites);
                let used = Cell::new(Use::Superseded);
                let _held = self.task.hold().await?;
                let slice = Slice {
                    bytes: file.size(),
                    ..slice
                };
                let deadline = persevere(&transaction, &ACCESS, async |transaction| {
                    self.enter(transaction, &slice, end, &used).await
                })
                .await?;
                self.task.postpone(deadline);
                Ok(used.get())
            }
        }
    }

    async fn enter(
        &self,
        transaction: &TransactionOf<D>,
        slice: &Slice,
        end: &Bytes,
        used: &Cell<Use>,
    ) -> Result<Version, Fault> {
        let (shop, records) = (&self.shop, &self.records);
        BEGIN.set(&self.task, end);
        let deadline = shop
            .bucket
            .extend(
                &shop.depot,
                transaction,
                &self.task,
                Parameters::Updated,
                None,
            )
            .await?;
        records.range_bytes().add(transaction, slice.bytes)?;
        records.range_file_count().add(transaction, 1)?;
        let files = records.range_files();
        let listed = files.entry(end).get(transaction).await?;
        if listed.is_none_or(|listed| listed.begin >= slice.begin) {
            files.entry(end).set(transaction, slice)?;
            used.set(Use::Listed);
        }
        transaction.commit().await?;
        Ok(deadline)
    }
}

impl<D: Depot> Draft<D> {
    async fn write(&mut self, rows: &[Row]) -> Result<(), Fault> {
        for row in rows {
            self.writer.write_row(&row.key, &row.value).await?;
        }
        self.keys += rows.len();
        Ok(())
    }
}

async fn received<H: Host>(permits: &Permits<H>, chunks: &Chunks) -> Result<Option<Chunk>, Fault> {
    match chunks.next().await {
        Ok(chunk) => {
            permits.release(chunk.bytes());
            Ok(Some(chunk))
        }
        Err(fault) if fault.code == ErrorCode::END_OF_STREAM => Ok(None),
        Err(fault) => Err(fault),
    }
}

pub async fn finish<D: Depot>(
    shop: Shop<D>,
    transaction: TransactionOf<D>,
    task: D::Task,
) -> Result<(), Fault> {
    let done = shop.done(&task);
    match SPLITS.demand(&task)? {
        true => split(&shop, &transaction, &task, done).await?,
        false => shop.reach(done, &transaction).await?,
    }
    shop.finish(&transaction, &task)?;
    described(&shop, &task, c"FileBackupRangeFinish")
}

async fn split<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    task: &D::Task,
    done: Milestone,
) -> Result<(), Fault> {
    ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let [begin, end] = [BEGIN.demand(task)?, END.demand(task)?];
    let rows = shop.knobs().shard_tasks as usize;
    let boundaries = shard_boundaries(transaction, &begin, &end, rows).await?;
    let records = BackupRecords::of_task(task)?;
    let order = |range: KeyRange, at: Option<Version>| {
        let order = RangeOrder {
            priority: shop.priority_of(task)?,
            range,
            completion: Completion::Joining(done.clone()),
            at,
        };
        Ok::<_, Fault>(begin_range_order(shop, transaction, &records, order))
    };
    let mut added = Vec::new();
    let mut next = begin.clone();
    for boundary in boundaries {
        if next != boundary {
            let range = KeyRange::new(next, boundary.clone()).map_err(Fault::genuine)?;
            added.push(order(range.clone(), None)?);
            shop.host().report(
                unsigned(Severity::Info, c"FileBackupRangeSplit")
                    .repeated(Repetition::OncePerMinute)
                    .detail(c"BackupUID", records.job())
                    .detail(c"BeginKey", Printable(&begin).to_string())
                    .detail(c"EndKey", Printable(&end).to_string())
                    .detail(c"SliceBeginKey", Printable(range.begin()).to_string())
                    .detail(c"SliceEndKey", Printable(range.end()).to_string()),
            );
        }
        next = boundary;
    }
    futures::future::try_join_all(added).await?;
    match next == end {
        true => Ok(()),
        false => {
            let range = KeyRange::new(next, end).map_err(Fault::genuine)?;
            let Priority(priority) = shop.priority_of(task)?;
            let at = Some(Version(i64::from(priority)));
            order(range, at)?.await.map(|_| ())
        }
    }
}
