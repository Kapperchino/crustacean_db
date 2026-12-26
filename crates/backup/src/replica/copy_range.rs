use std::rc::Rc;

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    protocol::Direction,
    selector::KeySelector,
    version::Version,
};
use crustacean_runtime::{
    event::Severity,
    fault::Fault,
    host::{Host, Odds, Site},
    permits::Permits,
    priority::Priority,
};
use futures::future::try_join_all;

use crate::{
    actor::Actor,
    database::{
        Attempt, Database, Dialect, Isolation, Row, Rows, Selection, Transaction, transact,
    },
    file::{
        depot::{ACCESS, Completion, Shop, Trade},
        reading::{Chunk, Chunks, Ending, Extent, Reading},
        restoring::{
            moving::Moving,
            records::{check_lock, set_range},
        },
        snapshot::shard_boundaries,
    },
    keys::INVALID,
    replica::{
        mirror::{Crowding, Mirror},
        order::{Order, WRITTEN, check_version, count_written, note_error, signal},
        records::{
            ADDED, APPLIED_END, BEGIN_KEY, END_KEY, RANGE_VERSION_COUNT, RANGE_VERSIONS, REMOVED,
            ReplicaRecords, version_in, version_value,
        },
    },
    task_bucket::{milestone::Milestone, task::Task, workshop::TransactionOf},
    trace::unsigned,
    wire::{Reader, Writer},
};

pub const TRADE: Trade = Trade {
    name: "dr_backup_range",
    version: 1,
};
const SPLIT_AT: &str = "addBackupRangeTasks";
const CONTINUES_AT: &str = "backupRangeBeginKey";
const SPLIT_PROTOCOL: u64 = 0x0fdb_00b0_7300_0000;
const MAP_ROWS: i32 = 2_000;
const FEW_MAP_ROWS: i32 = 2;
const LEAST_MAP_ROWS: i32 = 2;
const MAP_BYTES: i32 = 100_000;
const CROWDED_SECONDS: f64 = 1.0;
const READING_LITTLE: Site = Site {
    component: "DatabaseBackupAgent",
    number: 1,
};

pub fn order_range<T: Task>(parent: &T, range: [Bytes; 2], completion: Completion) -> Order {
    let [begin, end] = range;
    Order::within(parent, TRADE, completion)
        .with(BEGIN_KEY, begin)
        .with(END_KEY, end)
}

struct Batch {
    rows: Vec<Row>,
    version: Version,
    extent: Extent,
    bytes: i64,
}

impl From<Chunk> for Batch {
    fn from(chunk: Chunk) -> Self {
        Self {
            bytes: chunk.bytes(),
            rows: chunk.rows,
            version: chunk.version,
            extent: chunk.extent,
        }
    }
}

impl Batch {
    fn admits(&self, chunk: &Self, limit: i64) -> bool {
        let overflows = self.bytes > 0 && chunk.bytes > 0 && self.bytes + chunk.bytes > limit;
        self.version == chunk.version && !overflows
    }

    fn append(&mut self, chunk: Self) {
        self.rows.extend(chunk.rows);
        self.extent = chunk.extent;
        self.bytes += chunk.bytes;
    }

    fn end(&self, range: &KeyRange) -> Bytes {
        match (self.extent, self.rows.last()) {
            (Extent::Part, Some(last)) => successor(&last.key),
            _ => range.end().clone(),
        }
    }
}

#[derive(Clone, Copy)]
enum Surroundings {
    Apart,
    Adjacent,
    Enclosed,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Supply {
    Flowing,
    Exhausted,
}

enum Filling {
    Open(Option<Batch>),
    Closed(Option<Batch>),
}

#[derive(Clone)]
struct Cursor {
    begin: Bytes,
    row: usize,
}

enum Written {
    Part(Cursor),
    Everything,
    Postponed,
}

struct RangeCopy<M: Mirror> {
    shop: Shop<M>,
    database: M::Database,
    task: M::Task,
    records: ReplicaRecords,
    moving: Moving,
    range: KeyRange,
    permits: Rc<Permits<M::Host>>,
    chunks: Rc<Chunks>,
}

pub async fn execute<M: Mirror>(
    shop: Shop<M>,
    database: M::Database,
    task: M::Task,
) -> Result<(), Fault> {
    let permits = Permits::new(shop.host().clone(), shop.depot.knobs().lock_bytes);
    check_version(&shop, &database, &task, TRADE).await?;
    let [begin, end] = [BEGIN_KEY, END_KEY].map(|name| task.demand(name.as_bytes()));
    let boundaries = transact(&shop.depot.source(), async |transaction| {
        let limit = shop.depot.knobs().shard_tasks as usize;
        shard_boundaries(transaction, &begin, &end, limit).await
    })
    .await?;
    match boundaries.is_empty() {
        false => {
            task.set(SPLIT_AT.as_bytes(), &split_value(&boundaries));
            Ok(())
        }
        true => {
            let deadline = shop.host().now() + shop.depot.knobs().range_seconds;
            RangeCopy {
                records: ReplicaRecords::of_task(&task),
                moving: Moving {
                    added: task.demand(ADDED.as_bytes()),
                    removed: task.demand(REMOVED.as_bytes()),
                },
                range: KeyRange::new(begin, end).map_err(Fault::genuine)?,
                chunks: Rc::default(),
                shop,
                database,
                task,
                permits,
            }
            .run(deadline)
            .await
        }
    }
}

fn split_value(boundaries: &[Bytes]) -> Bytes {
    let count = Writer::default()
        .u64(SPLIT_PROTOCOL)
        .i32(boundaries.len() as i32);
    boundaries
        .iter()
        .fold(count, |writer, key| writer.text(key))
        .finish()
}

fn split_keys(value: &Bytes) -> Result<Vec<Bytes>, Fault> {
    let mut reader = Reader::versioned(value)?;
    let count = reader.i32()?;
    (0..count)
        .map(|_| reader.text().map(Bytes::copy_from_slice))
        .collect()
}

impl<M: Mirror> RangeCopy<M> {
    async fn run(self, deadline: f64) -> Result<(), Fault> {
        let _reading = Actor::launch(
            Reading {
                depot: self.shop.depot.clone(),
                database: self.shop.depot.source(),
                permits: self.permits.clone(),
                chunks: self.chunks.clone(),
                range: self.range.clone(),
                ending: Ending::Announced,
            }
            .run(),
        );
        let mut supply = Supply::Flowing;
        let mut kept = None;
        let mut begin = self.range.begin().clone();
        let mut held = None;
        let mut batch = self.gather(&mut kept, &mut supply).await?;
        while let Some(current) = batch.take() {
            batch = match self.shop.host().now() >= deadline {
                true => {
                    self.postpone(&begin);
                    None
                }
                false => {
                    let end = current.end(&self.range);
                    let transaction = held.insert(self.database.begin(Dialect::ReadsItsWrites));
                    match self.write(transaction, &current, begin, &end).await? {
                        Written::Postponed => None,
                        Written::Part(_) | Written::Everything => {
                            self.gather(&mut kept, &mut supply).await?
                        }
                    }
                }
            };
            begin = current.end(&self.range);
        }
        Ok(())
    }

    fn postpone(&self, begin: &Bytes) {
        self.task.set(CONTINUES_AT.as_bytes(), begin);
    }

    async fn gather(
        &self,
        kept: &mut Option<Batch>,
        supply: &mut Supply,
    ) -> Result<Option<Batch>, Fault> {
        let mut filling = match supply {
            Supply::Flowing => Filling::Open(kept.take()),
            Supply::Exhausted => Filling::Closed(kept.take()),
        };
        while let Filling::Open(batch) = filling {
            filling = match self.chunks.next().await {
                Ok(chunk) => self.add(batch, chunk, kept),
                Err(fault) if fault.code == ErrorCode::END_OF_STREAM => {
                    *supply = Supply::Exhausted;
                    Filling::Closed(batch)
                }
                Err(fault) => {
                    let message = format!("ERROR: {}", self.shop.depot.explain(fault));
                    note_error(&self.shop, &self.database, &self.task, &message).await?;
                    Err(fault)?
                }
            };
        }
        match filling {
            Filling::Open(batch) | Filling::Closed(batch) => Ok(batch),
        }
    }

    fn add(&self, batch: Option<Batch>, chunk: Chunk, kept: &mut Option<Batch>) -> Filling {
        let chunk = Batch::from(chunk);
        self.permits.release(chunk.bytes);
        let limit = self.shop.depot.knobs().batch_bytes;
        match batch {
            None => Filling::Open(Some(chunk)),
            Some(mut batch) if batch.admits(&chunk, limit) => {
                batch.append(chunk);
                Filling::Open(Some(batch))
            }
            Some(batch) => {
                *kept = Some(chunk);
                Filling::Closed(Some(batch))
            }
        }
    }

    async fn write(
        &self,
        transaction: &TransactionOf<M>,
        batch: &Batch,
        begin: Bytes,
        end: &Bytes,
    ) -> Result<Written, Fault> {
        let mut written = Written::Part(Cursor { begin, row: 0 });
        while let Written::Part(cursor) = &written {
            let attempt = Attempt::on(transaction)
                .settle(self.attempt(transaction, batch, cursor.clone(), end))
                .await;
            written = match attempt {
                Ok(written) => written,
                Err(fault) => {
                    transaction.recover(fault).await?;
                    written
                }
            };
        }
        Ok(written)
    }

    async fn attempt(
        &self,
        transaction: &TransactionOf<M>,
        batch: &Batch,
        cursor: Cursor,
        end: &Bytes,
    ) -> Result<Written, Fault> {
        transaction.reset()?;
        ACCESS
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        let prefix = self.records.under(RANGE_VERSIONS);
        let count_key = self.records.under(RANGE_VERSION_COUNT);
        let [first, last] =
            [&cursor.begin, end].map(|key| Bytes::from([prefix.as_ref(), key].concat()));
        let map = transaction.select(&self.map_selection(&first, &last)?);
        let applied = transaction.glance(&self.records.under(APPLIED_END));
        let count = transaction.glance(&count_key);
        let before = transaction.select(&neighbour(
            KeySelector::first_at_or_after(prefix.clone()),
            KeySelector::last_at_or_before(first.clone()),
            Direction::Reverse,
        )?);
        let past = KeyRange::starting_with(prefix.clone()).end().clone();
        let after = transaction.select(&neighbour(
            KeySelector::first_at_or_after(last.clone()),
            KeySelector::first_at_or_after(past),
            Direction::Forward,
        )?);
        let running = Actor::launch({
            let (shop, transaction, task) =
                (self.shop.clone(), transaction.clone(), self.task.clone());
            async move { shop.keep_running(&transaction, &task).await }
        });
        check_lock(transaction, self.records.job()?).await?;
        let (map, applied, count, before, after, ()) =
            futures::try_join!(map, applied, count, before, after, running)?;
        let (map, extent) = match map {
            Rows::Complete(rows) => (rows, Extent::Everything),
            Rows::Limited(rows) => (rows, Extent::Part),
        };
        let count = count.map_or(Ok(0), |count| {
            Reader::new(&count).array().map(i64::from_le_bytes)
        })?;
        let [before, after] = [before, after].map(|rows| is_copied(Vec::from(rows).first()));
        let surroundings = match (before?, after?) {
            (false, false) => Surroundings::Apart,
            (true, true) => Surroundings::Enclosed,
            (true, false) | (false, true) => Surroundings::Adjacent,
        };
        let applied = applied.as_deref().map_or(Ok(INVALID), version_in)?;
        match (
            self.is_crowded(count, surroundings),
            applied >= batch.version,
        ) {
            (true, _) => {
                self.announce_crowding(count);
                self.shop
                    .host()
                    .pause(CROWDED_SECONDS, Priority::DEFAULT_DELAY)
                    .await?;
                self.postpone(&cursor.begin);
                Ok(Written::Postponed)
            }
            (false, true) => {
                self.postpone(&cursor.begin);
                Ok(Written::Postponed)
            }
            (false, false) => {
                let map = Map::decoded(&prefix, [&cursor.begin, end], map, extent);
                self.copy(transaction, batch, cursor, map).await
            }
        }
    }

    fn map_selection(&self, first: &Bytes, last: &Bytes) -> Result<Selection, Fault> {
        let reads_little = self.shop.host().misbehaves(READING_LITTLE, Odds::Usual);
        let rows = match reads_little {
            true => FEW_MAP_ROWS,
            false => MAP_ROWS,
        };
        let range = KeyRange::new(first.clone(), last.clone()).map_err(Fault::genuine)?;
        Ok(Selection {
            begin: KeySelector::last_at_or_before(first.clone()),
            end: KeySelector::first_after(last.clone()),
            rows: Some(rows),
            bytes: Some(MAP_BYTES),
            least_rows: LEAST_MAP_ROWS,
            ..Selection::from(&range)
        })
    }

    fn is_crowded(&self, count: i64, surroundings: Surroundings) -> bool {
        let knobs = self.shop.depot.knobs();
        let is_beyond = match surroundings {
            Surroundings::Apart => count > knobs.crowded_ranges,
            Surroundings::Adjacent => count > knobs.overcrowded_ranges,
            Surroundings::Enclosed => false,
        };
        is_beyond && self.shop.depot.crowding() == Crowding::Heeded
    }

    fn announce_crowding(&self, count: i64) {
        if count > self.shop.depot.knobs().overcrowded_ranges {
            let warning = unsigned(Severity::Alarm, c"DBA_KeyRangeMapTooLarge");
            self.shop.host().report(warning);
        }
    }

    async fn copy(
        &self,
        transaction: &TransactionOf<M>,
        batch: &Batch,
        cursor: Cursor,
        map: Map,
    ) -> Result<Written, Fault> {
        let version = self.records.copied_ranges().pack(batch.version.0);
        let version = KeyRange::single(version);
        transaction.guard_reads(&version)?;
        transaction.guard_writes(&version)?;
        let mut row = cursor.row;
        let mut bytes = 0;
        let mut marks = Vec::new();
        for segment in map.segments()? {
            marks.push(self.claim_segment(transaction, batch, &segment)?);
            let rest = &batch.rows[row..];
            let passed = rest.partition_point(|row| row.key < segment.end());
            let first = rest[..passed].partition_point(|row| row.key < segment.begin());
            bytes += self.copy_rows(transaction, &rest[first..passed])?;
            row += passed;
        }
        try_join_all(marks).await?;
        transaction.commit().await?;
        count_written(&self.task, bytes)?;
        match map.extent {
            Extent::Everything => Ok(Written::Everything),
            Extent::Part => {
                transaction.reset()?;
                Ok(Written::Part(Cursor {
                    begin: map.last_key()?,
                    row,
                }))
            }
        }
    }

    fn claim_segment(
        &self,
        transaction: &TransactionOf<M>,
        batch: &Batch,
        segment: &KeyRange,
    ) -> Result<Actor<()>, Fault> {
        let cleared = KeyRange::new(
            self.moving.moved(segment.begin())?,
            self.moving.moved_end(segment.end())?,
        );
        transaction.clear(&cleared.map_err(Fault::genuine)?)?;
        let mark = Actor::launch(set_range(
            transaction.clone(),
            self.records.under(RANGE_VERSIONS),
            segment.clone(),
            version_value(batch.version),
        ));
        transaction.add(&self.records.under(RANGE_VERSION_COUNT), 1)?;
        Ok(mark)
    }

    fn copy_rows(&self, transaction: &TransactionOf<M>, rows: &[Row]) -> Result<i64, Fault> {
        rows.iter().try_fold(0, |bytes, row| {
            let key = self.moving.moved(&row.key)?;
            transaction.set(&key, &row.value)?;
            Ok(bytes + (key.len() + row.value.len()) as i64)
        })
    }
}

fn neighbour(
    begin: KeySelector,
    end: KeySelector,
    direction: Direction,
) -> Result<Selection, Fault> {
    let anywhere = KeyRange::new(Bytes::new(), Bytes::new()).map_err(Fault::genuine)?;
    Ok(Selection {
        begin,
        end,
        rows: Some(1),
        isolation: Isolation::Snapshot,
        direction,
        ..Selection::from(&anywhere)
    })
}

fn is_copied(row: Option<&Row>) -> Result<bool, Fault> {
    match row {
        Some(row) if !row.value.is_empty() => version_in(&row.value).map(|at| at != INVALID),
        _ => Ok(false),
    }
}

struct Map {
    rows: Vec<Row>,
    extent: Extent,
}

impl Map {
    fn decoded(prefix: &Bytes, range: [&Bytes; 2], rows: Vec<Row>, extent: Extent) -> Self {
        let [begin, end] = range.map(|key| Bytes::from([prefix.as_ref(), key].concat()));
        let own = |row: &&Row| row.key.starts_with(prefix);
        let value = |row: Option<&Row>| row.map_or(Bytes::new(), |row| row.value.clone());
        let first = rows.first().filter(own).filter(|row| row.key <= begin);
        let extent = match rows.last() {
            Some(last) if last.key >= end => Extent::Everything,
            _ => extent,
        };
        let within = rows
            .iter()
            .filter(|row| row.key > begin && row.key < end)
            .map(|row| Row {
                key: row.key.slice(prefix.len()..),
                value: row.value.clone(),
            });
        let mut decoded: Vec<Row> = std::iter::once(Row {
            key: range[0].clone(),
            value: value(first),
        })
        .chain(within)
        .collect();
        let past = rows.last().filter(own).filter(|row| row.key > end);
        let carried = match past {
            Some(_) => value(decoded.last()),
            None => value(rows.last()),
        };
        let closing = Row {
            key: range[1].clone(),
            value: carried,
        };
        decoded.extend((extent == Extent::Everything).then_some(closing));
        Self {
            rows: decoded,
            extent,
        }
    }

    fn segments(&self) -> Result<Vec<KeyRange>, Fault> {
        self.rows
            .windows(2)
            .map(|pair| {
                let range = KeyRange::new(pair[0].key.clone(), pair[1].key.clone());
                let is_missing = match pair[0].value.len() < size_of::<Version>() {
                    true => false,
                    false => version_in(&pair[0].value)? == INVALID,
                };
                Ok(is_missing.then_some(range.map_err(Fault::genuine)?))
            })
            .filter_map(Result::transpose)
            .collect()
    }

    fn last_key(&self) -> Result<Bytes, Fault> {
        self.rows
            .last()
            .map(|row| row.key.clone())
            .ok_or_else(|| Fault::violated("a range map has a first row"))
    }
}

pub async fn finish<M: Mirror>(
    shop: Shop<M>,
    transaction: TransactionOf<M>,
    task: M::Task,
) -> Result<(), Fault> {
    let done = shop.done(&task);
    ReplicaRecords::of_task(&task)
        .range_bytes()
        .add(&transaction, WRITTEN.find(&task)?.unwrap_or(0))?;
    let split = task.find(SPLIT_AT.as_bytes());
    let end = || task.demand(END_KEY.as_bytes());
    let continued = || {
        task.find(CONTINUES_AT.as_bytes())
            .filter(|begin| *begin < end())
    };
    match (split, continued()) {
        (Some(keys), _) => {
            let keys = split_keys(&keys)?;
            futures::try_join!(split_up(&shop, &transaction, &task, keys, done), async {
                shop.finish(&transaction, &task)
            })
            .map(|_| ())
        }
        (None, Some(begin)) => {
            let order = order_range(&task, [begin, end()], signal(&done));
            let ordered = order.send(&shop, &transaction);
            shop.finish(&transaction, &task)?;
            ordered.await.map(|_| ())
        }
        (None, None) => shop.settle_with(done, &transaction, &task).await,
    }
}

async fn split_up<M: Mirror>(
    shop: &Shop<M>,
    transaction: &TransactionOf<M>,
    task: &M::Task,
    keys: Vec<Bytes>,
    done: Milestone,
) -> Result<(), Fault> {
    ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let begins = std::iter::once(task.demand(BEGIN_KEY.as_bytes())).chain(keys.iter().cloned());
    let ends = keys
        .iter()
        .cloned()
        .chain([task.demand(END_KEY.as_bytes())]);
    let orders: Vec<Actor<Bytes>> = begins
        .zip(ends)
        .filter(|(begin, end)| begin != end)
        .map(|(begin, end)| {
            let completion = Completion::Joining(done.clone());
            order_range(task, [begin, end], completion).send(shop, transaction)
        })
        .collect();
    try_join_all(orders).await.map(|_| ())
}
