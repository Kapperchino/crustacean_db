use crate::file::restoring::writing::write_limit;
use std::cell::RefCell;

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
};
use futures::future::try_join_all;

use crate::{
    actor::Actor,
    config::Ranges,
    database::{Database, Dialect, Privilege, Row, Transaction, persevere},
    file::decoding::read_ranges,
    file::{
        depot::{ACCESS, Archive, Block, Depot, Shop, Tenancy, Tenants, Trade},
        restoring::{
            moving::Moving,
            records::{FileKind, RestoreFile, RestoreRecords, check_lock, set_range},
            writing::{FILE, LENGTH, OFFSET, Pace, Share, write_shares},
        },
        schema::{MISSING, Parameter},
    },
    task_bucket::workshop::TransactionOf,
    trace::{Printable, unsigned},
};

pub const TRADE: Trade = Trade {
    name: "restore_range_data",
    version: 1,
};
const ONE_RANGE: Parameter<KeyRange> = Parameter::named("originalFileRange");
const RANGES: Parameter<Ranges> = Parameter::named("originalFileRanges");
const OLD_PARAMETER: Site = Site {
    component: "FileBackupAgent",
    number: 9,
};
const GONE: [ErrorCode; 3] = [ErrorCode(2707), ErrorCode(2131), ErrorCode(2702)];

struct Goal<A> {
    archive: A,
    ranges: Vec<KeyRange>,
    moving: Moving,
}

struct Loading<'a, D: Depot> {
    shop: &'a Shop<D>,
    task: &'a D::Task,
    transaction: TransactionOf<D>,
    records: RestoreRecords,
    file: RestoreFile,
    block: Block,
    tenants: Option<<D as Depot>::Tenants>,
    checks: RefCell<Vec<Operation<()>>>,
}

struct Contents<'a> {
    begin: &'a Bytes,
    end: &'a Bytes,
    rows: &'a [Row],
}

impl<'a> TryFrom<&'a [Row]> for Contents<'a> {
    type Error = Fault;

    fn try_from(block: &'a [Row]) -> Result<Self, Fault> {
        match block {
            [first, rows @ .., last] => Ok(Self {
                begin: &first.key,
                end: &last.key,
                rows,
            }),
            _ => Err(Fault::violated("a range block has a begin and an end")),
        }
    }
}

impl<'a> Contents<'a> {
    fn within(&self, wanted: &KeyRange) -> &'a [Row] {
        let is_wanted = |row: &Row| wanted.contains(&row.key);
        match self.rows.iter().position(is_wanted) {
            None => &[],
            Some(first) => {
                let last = self.rows.iter().rposition(is_wanted).unwrap_or(first);
                &self.rows[first..=last]
            }
        }
    }
}

struct Piece<'a> {
    rows: &'a [Row],
    original: KeyRange,
    target: KeyRange,
    moving: &'a Moving,
}

pub async fn execute<D: Depot>(
    shop: Shop<D>,
    database: D::Database,
    task: D::Task,
) -> Result<(), Fault> {
    let mut loading = Loading {
        shop: &shop,
        task: &task,
        transaction: database.begin(Dialect::ReadsItsWrites),
        records: RestoreRecords::of_task(&task)?,
        file: FILE.demand(&task)?,
        block: Block {
            offset: OFFSET.demand(&task)?,
            bytes: LENGTH.demand(&task)?,
        },
        tenants: None,
        checks: RefCell::default(),
    };
    let start = unsigned(Severity::Info, c"FileRestoreRangeStart");
    shop.host()
        .report(loading.about(start).detail(c"TaskInstance", 0_i64));
    let goal = loading.read_goal(&database).await?;
    let source = goal.archive.open(&loading.file.name).await?;
    let read = read_ranges(&shop, &database, &source, loading.block);
    match read.await {
        Err(fault) if GONE.contains(&fault.code) => Ok(()),
        Err(fault) => Err(fault),
        Ok(rows) => {
            let tenancy = shop.depot.configuration(&database).await?.tenancy;
            loading.tenants = match (tenancy, shop.host().setting()) {
                (Tenancy::Required, Setting::Simulated) => {
                    Some(shop.depot.tenants(&database).await?)
                }
                _ => None,
            };
            loading.load(&goal, &rows).await
        }
    }
}

impl<D: Depot> Loading<'_, D> {
    fn about(&self, event: Event) -> Event {
        event
            .repeated(Repetition::OncePerMinute)
            .detail(c"RestoreUID", self.records.job())
            .detail(c"FileName", self.file.label())
            .detail(c"FileVersion", self.file.version.0)
            .detail(c"FileSize", self.file.bytes)
            .detail(c"ReadOffset", self.block.offset)
            .detail(c"ReadLen", self.block.bytes)
    }

    async fn read_goal(&self, database: &D::Database) -> Result<Goal<D::Archive>, Fault> {
        let (shop, records) = (self.shop, &self.records);
        persevere(&self.transaction, &ACCESS, async |transaction| {
            let described = transaction.property(&records.container()).await?;
            let archive = shop.depot.archive(&described.ok_or(MISSING)?)?;
            let archive = archive.through_proxy()?;
            let ranges = Actor::launch({
                let (records, shop, transaction) =
                    (records.clone(), shop.clone(), transaction.clone());
                async move { records.ranges(&shop, &transaction).await }
            });
            let [added, removed] =
                [records.added_prefix(), records.removed_prefix()].map(|prefix| {
                    let transaction = transaction.clone();
                    Actor::launch(async move { prefix.get(&transaction).await })
                });
            shop.keep_running(transaction, self.task).await?;
            let checked = shop.check_version(database, self.task, TRADE);
            let (ranges, added, removed, ()) = futures::try_join!(ranges, added, removed, checked)?;
            Ok(Goal {
                archive,
                ranges,
                moving: Moving {
                    removed: removed.unwrap_or_default(),
                    added: added.unwrap_or_default(),
                },
            })
        })
        .await
    }

    async fn load(&self, goal: &Goal<D::Archive>, rows: &[Row]) -> Result<(), Fault> {
        let contents = Contents::try_from(rows)?;
        let mut originals = Vec::new();
        for wanted in &goal.ranges {
            let begin = contents.begin.clone().max(wanted.begin().clone());
            let end = contents.end.clone().min(wanted.end().clone());
            if begin < end {
                let original = KeyRange::new(begin, end).map_err(Fault::genuine)?;
                originals.push(original.clone());
                self.load_piece(&Piece {
                    rows: contents.within(wanted),
                    target: KeyRange::new(
                        goal.moving.moved(original.begin())?,
                        goal.moving.moved_end(original.end())?,
                    )
                    .map_err(Fault::genuine)?,
                    original,
                    moving: &goal.moving,
                })
                .await?;
            }
        }
        match originals.as_slice() {
            [] => {}
            [first, ..] => {
                let is_old = self.shop.host().misbehaves(OLD_PARAMETER, Odds::Usual);
                match is_old && goal.ranges.len() == 1 {
                    true => ONE_RANGE.set(self.task, first),
                    false => RANGES.set(self.task, &Ranges(originals)),
                }
            }
        }
        Ok(())
    }

    async fn load_piece(&self, piece: &Piece<'_>) -> Result<(), Fault> {
        let limit = write_limit(self.shop, FileKind::Range);
        write_shares(
            &self.transaction,
            piece.rows.len(),
            limit,
            Pace::AtLeastOnce,
            async |share| self.write(piece, share).await,
        )
        .await
    }

    async fn write(&self, piece: &Piece<'_>, share: Share) -> Result<usize, Fault> {
        let transaction = &self.transaction;
        let rows = &piece.rows[share.start..];
        let taken = share.end(rows.iter().map(|row| row.key.len() + row.value.len()));
        let begin = match share.start {
            0 => piece.target.begin().clone(),
            start => piece.moving.moved(&piece.rows[start].key)?,
        };
        let end = match piece.rows.get(taken.start) {
            None => piece.target.end().clone(),
            Some(row) => piece.moving.moved(&row.key)?,
        };
        let cleared = KeyRange::new(begin, end).map_err(Fault::genuine)?;
        transaction.clear(&cleared)?;
        for row in &piece.rows[share.start..taken.start] {
            transaction.claim(Privilege::UnguardedNextWrite)?;
            let key = piece.moving.moved(&row.key)?;
            if let Some(tenants) = &self.tenants {
                self.checks.borrow_mut().push(tenants.check(&key));
            }
            transaction.set(&key, &row.value)?;
        }
        self.records.bytes_written().add(transaction, taken.bytes)?;
        let locked = Actor::launch({
            let (transaction, job) = (transaction.clone(), self.records.job());
            async move { check_lock(&transaction, job).await }
        });
        self.shop.keep_running(transaction, self.task).await?;
        locked.await?;
        transaction.commit().await?;
        self.checks.take();
        let Version(committed) = transaction.committed_version();
        let event = unsigned(Severity::Info, c"FileRestoreCommittedRange");
        self.shop.host().report(
            self.about(event)
                .detail(c"CommitVersion", committed)
                .detail(c"BeginRange", Printable(cleared.begin()).to_string())
                .detail(c"EndRange", Printable(cleared.end()).to_string())
                .detail(c"StartIndex", share.start)
                .detail(c"EndIndex", taken.start)
                .detail(c"DataSize", piece.rows.len())
                .detail(c"Bytes", taken.bytes)
                .detail(c"OriginalFileRange", shown(&piece.original))
                .detail(c"TaskInstance", 0_i64),
        );
        Ok(taken.start)
    }
}

fn shown(range: &KeyRange) -> String {
    format!("{} - {}", Printable(range.begin()), Printable(range.end()))
}

pub async fn finish<D: Depot>(
    shop: Shop<D>,
    transaction: TransactionOf<D>,
    task: D::Task,
) -> Result<(), Fault> {
    let records = RestoreRecords::of_task(&task)?;
    records.blocks_finished().add(&transaction, 1)?;
    let ranges = match RANGES.find(&task)? {
        Some(Ranges(ranges)) => ranges,
        None => ONE_RANGE.find(&task)?.into_iter().collect(),
    };
    let Version(version) = FILE.demand(&task)?.version;
    let updates: Vec<Actor<()>> = ranges
        .into_iter()
        .map(|range| {
            let transaction = transaction.clone();
            let versions = records.range_versions();
            Actor::launch(set_range(
                transaction,
                versions,
                range,
                version.to_le_bytes(),
            ))
        })
        .collect();
    futures::try_join!(shop.settle(&transaction, &task), try_join_all(updates)).map(|_| ())
}
