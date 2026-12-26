use std::rc::Rc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, number::General, version::Version};
use crustacean_runtime::{event::Severity, fault::Fault, host::Host, permits::Permits};
use futures::future::try_join_all;

use crate::{
    actor::Actor,
    database::{Database, Dialect, Privilege, Row, Transaction, persevere},
    file::{
        depot::{Completion, Shop, Trade},
        logs::{Blocks, LOG_PREFIX, log_prefix},
        restoring::records::check_lock,
    },
    replica::{
        grouping::{GroupedReading, Groups, log_version, row_bytes},
        mirror::Mirror,
        order::{Order, WRITTEN, check_version, count_written, note_error, signal},
        records::{
            BEGIN_VERSION, COPIED_LOGS, DESTINATION, END_VERSION, ReplicaRecords, version_of,
            version_value,
        },
    },
    task_bucket::{task::Task, workshop::TransactionOf},
    trace::unsigned,
};

pub const TRADE: Trade = Trade {
    name: "dr_copy_log_range",
    version: 1,
};
pub const LEGACY_TRADE: Trade = Trade {
    name: "db_copy_log_range",
    version: 1,
};
const CONTINUES_AT: &str = "nextBeginVersion";
const FAILED: ErrorCode = ErrorCode(2300);
const LEGACY_BLOCKS: i64 = 2;

pub struct LogSpan {
    pub begin: Version,
    pub end: Version,
}

pub fn order_logs(
    parent: &impl Task,
    trade: Trade,
    span: LogSpan,
    completion: Completion,
) -> Order {
    Order::within(parent, trade, completion)
        .urgent()
        .at(BEGIN_VERSION, span.begin)
        .at(END_VERSION, span.end)
}

struct Source<M: Mirror> {
    permits: Rc<Permits<M::Host>>,
    groups: Rc<Groups>,
    _reading: Actor<()>,
}

impl<M: Mirror> Source<M> {
    fn open(shop: &Shop<M>, permits: Rc<Permits<M::Host>>, range: KeyRange) -> Self {
        let groups = Rc::<Groups>::default();
        let reading = GroupedReading {
            keeper: shop.depot.clone(),
            database: shop.depot.source(),
            permits: permits.clone(),
            groups: groups.clone(),
            range,
        };
        Self {
            permits,
            groups,
            _reading: Actor::launch(reading.run()),
        }
    }

    fn stream(&self) -> Stream<M> {
        Stream {
            permits: self.permits.clone(),
            groups: self.groups.clone(),
            supply: Supply::Flowing,
            kept: None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Supply {
    Flowing,
    Exhausted,
}

struct Stream<M: Mirror> {
    permits: Rc<Permits<M::Host>>,
    groups: Rc<Groups>,
    supply: Supply,
    kept: Option<Vec<Row>>,
}

#[derive(Default)]
struct Load {
    groups: Vec<Vec<Row>>,
    bytes: i64,
}

impl<M: Mirror> Stream<M> {
    fn is_empty(&self) -> bool {
        self.supply == Supply::Exhausted && self.kept.is_none()
    }

    async fn gather(&mut self, limit: i64) -> Result<Vec<Vec<Row>>, Fault> {
        let mut load = Load::default();
        self.kept.take().into_iter().for_each(|rows| {
            load.bytes += row_bytes(&rows);
            load.groups.push(rows);
        });
        while self.supply == Supply::Flowing && self.kept.is_none() {
            match self.groups.next().await {
                Ok(group) => {
                    let bytes = group.bytes();
                    self.permits.release(bytes);
                    match load.bytes + bytes >= limit {
                        true => self.kept = Some(group.rows),
                        false => {
                            load.groups.push(group.rows);
                            load.bytes += bytes;
                        }
                    }
                }
                Err(fault) if fault.code == ErrorCode::END_OF_STREAM => {
                    self.supply = Supply::Exhausted;
                }
                Err(fault) => Err(fault)?,
            }
        }
        Ok(load.groups)
    }
}

#[derive(Clone, Copy)]
enum Term {
    Running { since: Instant, limit: Duration },
    Expired { last: Version },
    Unlimited,
}

struct Cut {
    rows: Vec<Row>,
    next: Option<Version>,
}

impl Term {
    fn cut(self, groups: Vec<Vec<Row>>) -> Result<Cut, Fault> {
        groups.into_iter().try_fold(
            Cut {
                rows: Vec::new(),
                next: None,
            },
            |mut cut, mut group| {
                let versions = group
                    .iter()
                    .map(|row| log_version(&row.key))
                    .collect::<Result<Vec<_>, _>>()?;
                let excess = match self {
                    Self::Expired { last } => versions.iter().position(|version| *version > last),
                    Self::Running { .. } | Self::Unlimited => None,
                };
                if let Some(excess) = excess {
                    group.truncate(excess);
                    cut.next = Some(versions[excess]);
                }
                cut.rows.extend(group);
                Ok(cut)
            },
        )
    }

    fn renewed(self, last_key: Option<&Bytes>) -> Result<Self, Fault> {
        match self {
            Self::Expired { .. } | Self::Unlimited => Ok(self),
            Self::Running { since, limit } => match (since.elapsed() >= limit, last_key) {
                (true, Some(key)) => Ok(Self::Expired {
                    last: log_version(key)?,
                }),
                _ => Ok(self),
            },
        }
    }
}

#[derive(Clone)]
struct LogCopy<M: Mirror> {
    shop: Shop<M>,
    database: M::Database,
    task: M::Task,
    records: ReplicaRecords,
    skipped_bytes: usize,
    added: Bytes,
}

impl<M: Mirror> LogCopy<M> {
    fn renaming(shop: Shop<M>, database: M::Database, task: M::Task) -> Self {
        let records = ReplicaRecords::of_task(&task);
        let destination = task.demand(DESTINATION.as_bytes());
        Self {
            skipped_bytes: LOG_PREFIX.len() + destination.len(),
            added: records.under(COPIED_LOGS),
            shop,
            database,
            task,
            records,
        }
    }

    fn keeping(shop: Shop<M>, database: M::Database, task: M::Task) -> Self {
        Self {
            skipped_bytes: LOG_PREFIX.len(),
            added: Bytes::from_static(COPIED_LOGS),
            records: ReplicaRecords::of_task(&task),
            shop,
            database,
            task,
        }
    }

    async fn dump(self, stream: Stream<M>, term: Term) -> Result<Option<Version>, Fault> {
        self.database.discard_unbound(Dialect::Native);
        let mut held = None;
        match self.copy_stream(stream, term, &mut held).await {
            Err(fault) if fault.code != FAILED => {
                let reason = self.shop.depot.explain(fault);
                let message = format!("ERROR: Failed to dump mutations because of error {reason}");
                note_error(&self.shop, &self.database, &self.task, &message).await?;
                Err(fault)
            }
            copied => copied,
        }
    }

    async fn copy_stream(
        &self,
        mut stream: Stream<M>,
        mut term: Term,
        held: &mut Option<TransactionOf<M>>,
    ) -> Result<Option<Version>, Fault> {
        let limit = self.shop.depot.knobs().batch_bytes;
        let mut last_key = None;
        let mut next = None;
        while next.is_none() && !stream.is_empty() {
            let cut = term.cut(stream.gather(limit).await?)?;
            let transaction = held.insert(self.database.begin(Dialect::Native));
            persevere(transaction, &[], async |transaction| {
                self.write(transaction, &cut.rows).await
            })
            .await?;
            last_key = cut.rows.last().map(|row| row.key.clone()).or(last_key);
            next = cut.next;
            term = match next {
                Some(_) => term,
                None => term.renewed(last_key.as_ref())?,
            };
        }
        Ok(next)
    }

    async fn write(&self, transaction: &TransactionOf<M>, rows: &[Row]) -> Result<(), Fault> {
        transaction.claim(Privilege::LockAware)?;
        self.shop.depot.widen(transaction);
        check_lock(transaction, self.records.job()?).await?;
        rows.first()
            .into_iter()
            .try_for_each(|row| transaction.guard_reads(&KeyRange::single(row.key.clone())))?;
        rows.iter().try_for_each(|row| {
            let key = [self.added.as_ref(), &row.key[self.skipped_bytes..]].concat();
            transaction.set(&key, &row.value)
        })?;
        transaction.commit().await?;
        let bytes: usize = rows.iter().map(|row| row.key.len() + row.value.len()).sum();
        count_written(&self.task, bytes as i64)
    }
}

fn first_blocks(span: &LogSpan, block_versions: i64, blocks: i64) -> Version {
    let whole = ((span.begin.0 - 1) / block_versions + blocks) * block_versions;
    span.end.min(Version(whole))
}

pub async fn execute<M: Mirror>(
    shop: Shop<M>,
    database: M::Database,
    task: M::Task,
) -> Result<(), Fault> {
    check_version(&shop, &database, &task, TRADE).await?;
    let span = LogSpan {
        begin: version_of(&task, BEGIN_VERSION)?,
        end: version_of(&task, END_VERSION)?,
    };
    let knobs = *shop.depot.knobs();
    let blocks = 1 + knobs.copied_blocks + knobs.extra_blocks;
    let until = first_blocks(&span, knobs.copied_block_versions, blocks);
    let prefix = log_prefix(&task.demand(DESTINATION.as_bytes()));
    let ranges = Blocks {
        versions: knobs.copied_block_versions,
        versions_per_hash: knobs.hashed_versions,
    }
    .ranges(&prefix, &(span.begin..until))?;
    let term = Term::Running {
        since: Instant::now(),
        limit: Duration::from_secs_f64(knobs.copy_seconds),
    };
    let mut sources: Vec<Source<M>> = Vec::new();
    let mut reached = span.begin;
    let mut current = 0;
    let mut aborted = None;
    while aborted.is_none() && current < ranges.len() {
        let wanted = ranges.len().min(current + knobs.prefetched_blocks as usize);
        for range in &ranges[sources.len().min(wanted)..wanted] {
            let permits = Permits::new(shop.host().clone(), knobs.read_ahead_bytes);
            sources.push(Source::open(&shop, permits, range.clone()));
        }
        let copy = LogCopy::renaming(shop.clone(), database.clone(), task.clone());
        aborted = copy.dump(sources[current].stream(), term).await?;
        reached = match aborted {
            Some(next) => next,
            None => log_version(ranges[current].end())?,
        };
        current += usize::from(aborted.is_none());
    }
    if aborted.is_some() {
        shop.host().report(
            unsigned(Severity::Info, c"CopyLogRangeTaskFuncAborted")
                .detail(
                    c"DurationNanos",
                    General::brief(knobs.copy_seconds).to_string(),
                )
                .detail(c"RangeN", current as i64)
                .detail(c"BytesWritten", WRITTEN.find(&task)?.unwrap_or(0)),
        );
        sources.drain(current..).rev().for_each(drop);
    }
    continue_from(&task, reached, span.end);
    Ok(())
}

pub async fn execute_legacy<M: Mirror>(
    shop: Shop<M>,
    database: M::Database,
    task: M::Task,
) -> Result<(), Fault> {
    let knobs = *shop.depot.knobs();
    let permits = Permits::new(shop.host().clone(), knobs.lock_bytes);
    check_version(&shop, &database, &task, LEGACY_TRADE).await?;
    let span = LogSpan {
        begin: version_of(&task, BEGIN_VERSION)?,
        end: version_of(&task, END_VERSION)?,
    };
    let blocks = LEGACY_BLOCKS + knobs.extra_blocks;
    let until = first_blocks(&span, knobs.block_versions, blocks);
    let records = ReplicaRecords::of_task(&task);
    let ranges = Blocks {
        versions: knobs.block_versions,
        versions_per_hash: knobs.hashed_versions,
    }
    .ranges(&log_prefix(&records.log), &(span.begin..until))?;
    let mut sources = Vec::new();
    let mut dumps = Vec::new();
    for range in ranges {
        let source = Source::open(&shop, permits.clone(), range);
        let copy = LogCopy::keeping(shop.clone(), database.clone(), task.clone());
        dumps.push(Actor::launch(copy.dump(source.stream(), Term::Unlimited)));
        sources.push(source);
    }
    try_join_all(dumps).await?;
    continue_from(&task, until, span.end);
    Ok(())
}

fn continue_from(task: &impl Task, reached: Version, end: Version) {
    if reached < end {
        task.set(CONTINUES_AT.as_bytes(), &version_value(reached));
    }
}

pub async fn finish<M: Mirror>(
    shop: Shop<M>,
    transaction: TransactionOf<M>,
    task: M::Task,
    trade: Trade,
) -> Result<(), Fault> {
    let end = version_of(&task, END_VERSION)?;
    let done = shop.done(&task);
    ReplicaRecords::of_task(&task)
        .log_bytes()
        .add(&transaction, WRITTEN.find(&task)?.unwrap_or(0))?;
    match task.find(CONTINUES_AT.as_bytes()) {
        None => shop.settle_with(done, &transaction, &task).await,
        Some(_) => {
            let span = LogSpan {
                begin: version_of(&task, CONTINUES_AT)?,
                end,
            };
            let order = order_logs(&task, trade, span, signal(&done));
            let ordered = order.send(&shop, &transaction);
            shop.finish(&transaction, &task)?;
            ordered.await.map(|_| ())
        }
    }
}
