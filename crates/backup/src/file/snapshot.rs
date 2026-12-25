use crate::file::back_range::begin_range_order;
use crate::file::manifest::order_manifest;
use std::{cell::Cell, time::Instant};

use bytes::Bytes;
use crustacean_core::{
    key::{KeyRange, successor},
    version::Version,
};
use crustacean_runtime::{
    event::{Repetition, Severity},
    fault::Fault,
    host::{Host, Odds, Setting, Site},
    priority::Priority as Urgency,
};

use crate::{
    config::Ranges,
    database::{Database, Dialect, Transaction, persevere},
    file::{
        back_range::RangeOrder,
        depot::{ACCESS, Completion, Depot, Errand, SCHEDULED_AT, Shop, Trade},
        records::BackupRecords,
        schema::{Page, Parameter},
        shards::{Board, Coverage, LAST, Shards},
    },
    task_bucket::{milestone::Milestone, task::Priority, workshop::TransactionOf},
    trace::{Printable, unsigned},
};

pub const TRADE: Trade = Trade {
    name: "file_backup_dispatch_ranges_5.2",
    version: 1,
};
const SHARDS_BEHIND: Parameter<i64> = Parameter::named("shardsBehind");
const FINISHED: Parameter<bool> = Parameter::named("snapshotFinished");
const NEXT_DISPATCH: Parameter<Version> = Parameter::named("nextDispatchVersion");
const KEY_SERVERS: &[u8] = b"\xff/keyServers/";
const SIMULATED_DISPATCHES: f64 = 5.0;
const ODD_BATCH: Site = Site {
    component: "FileBackupAgent",
    number: 2,
};

pub async fn order_snapshot<D: Depot>(
    shop: &Shop<D>,
    transaction: &TransactionOf<D>,
    records: &BackupRecords,
    completion: Completion,
    after: Option<Milestone>,
    at: Option<Version>,
) -> Result<Bytes, Fault> {
    let errand = Errand {
        priority: Priority(1),
        after,
        settings: at.map(|at| SCHEDULED_AT.to(&at)).into_iter().collect(),
        ..Errand::new(TRADE, &records.0, completion)
    };
    shop.send(transaction, errand).await
}

pub async fn yielded<D: Depot>(shop: &Shop<D>) -> Result<(), Fault> {
    match shop.host().give_way(Urgency::DEFAULT_YIELD) {
        Some(turn) => turn.await,
        None => Ok(()),
    }
}

pub async fn shard_boundaries(
    transaction: &impl Transaction,
    begin: &Bytes,
    end: &Bytes,
    rows: usize,
) -> Result<Vec<Bytes>, Fault> {
    ACCESS
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let [begin, end] = [begin, end].map(|key| Bytes::from([KEY_SERVERS, key].concat()));
    let range = KeyRange::new(successor(&begin), end).map_err(Fault::genuine)?;
    let rows = Vec::from(transaction.scan(&range, rows).await?);
    Ok(rows
        .into_iter()
        .map(|row| row.key.slice(KEY_SERVERS.len()..))
        .collect())
}

struct Plan {
    begin: Version,
    target_end: Version,
    interval_seconds: i64,
    ranges: Ranges,
    latest_end: Option<Version>,
    batch: Milestone,
    batch_size: i64,
}

#[derive(Clone, Copy)]
struct Progress {
    done: i64,
    pending: i64,
}

struct Schedule {
    next: Version,
    expected: i64,
    to_dispatch: i64,
    behind: i64,
    elapsed: f64,
}

struct Dispatcher<'a, D: Depot> {
    shop: &'a Shop<D>,
    transaction: TransactionOf<D>,
    task: &'a D::Task,
    records: BackupRecords,
}

pub async fn execute<D: Depot>(
    shop: Shop<D>,
    database: D::Database,
    task: D::Task,
) -> Result<(), Fault> {
    shop.check_version(&database, &task, TRADE).await?;
    let started = Instant::now();
    let dispatcher = Dispatcher {
        shop: &shop,
        transaction: database.begin(Dialect::ReadsItsWrites),
        task: &task,
        records: BackupRecords::of_task(&task)?,
    };
    let mut shards = dispatcher.read_shards().await?;
    let now = Cell::new(Version(0));
    let plan = dispatcher.read_plan(&now).await?;
    let dispatched = dispatcher.read_dispatched(&now).await?;
    let now = now.get();
    dispatcher.mark_dispatched(&mut shards, &dispatched).await?;
    dispatcher.skip_unwanted(&mut shards, &plan.ranges).await?;
    let progress = dispatcher.count(&shards).await?;
    let board = Board::from(shards);
    if shop.host().scrutinizes() && !board.is_coalesced() {
        Err(Fault::violated("equal neighbours were coalesced"))?;
    }
    yielded(&shop).await?;
    match progress.pending {
        0 => {
            dispatcher.report_finished(&plan, now, progress, None);
            FINISHED.set(&task, &true);
            Ok(())
        }
        _ => {
            let schedule = dispatcher.schedule(&plan, now, progress);
            NEXT_DISPATCH.set(&task, &schedule.next);
            SHARDS_BEHIND.set(&task, &schedule.behind);
            dispatcher.report_schedule(&plan, now, progress, &schedule);
            let progress = dispatcher
                .dispatch(board, &plan, now, progress, &schedule)
                .await?;
            if progress.pending == 0 {
                dispatcher.report_finished(&plan, now, progress, Some(started));
                FINISHED.set(&task, &true);
            }
            Ok(())
        }
    }
}

impl<D: Depot> Dispatcher<'_, D> {
    async fn read_shards(&self) -> Result<Shards, Fault> {
        let last = Bytes::from_static(LAST);
        let rows = self.shop.knobs().row_limit as usize;
        let mut shards = Shards::default();
        let mut rest = Some(Bytes::new());
        while let Some(begin) = rest {
            let (boundaries, ()) = persevere(&self.transaction, &ACCESS, async |transaction| {
                futures::try_join!(
                    shard_boundaries(transaction, &begin, &last, rows),
                    self.shop.keep_running(transaction, self.task),
                )
            })
            .await?;
            rest = boundaries.last().map(|boundary| successor(boundary));
            boundaries
                .into_iter()
                .for_each(|boundary| shards.split(boundary));
            if rest.is_some() {
                self.transaction.reset()?;
            }
        }
        Ok(shards)
    }

    async fn read_plan(&self, now: &Cell<Version>) -> Result<Plan, Fault> {
        self.transaction.reset()?;
        let records = &self.records;
        persevere(&self.transaction, &ACCESS, async |transaction| {
            let (begin, target_end, ranges, interval, batch, size, latest, version, ()) = futures::try_join!(
                records.snapshot_begin().demand(transaction),
                records.snapshot_target_end().demand(transaction),
                records.ranges().demand(transaction),
                records.interval_seconds().demand(transaction),
                records.batch_milestone().get(transaction),
                records.batch_size().get(transaction),
                records.latest_snapshot_end().get(transaction),
                self.shop.current_version(transaction),
                self.shop.keep_running(transaction, self.task),
            )?;
            now.set(version);
            let (batch, batch_size) = match batch {
                Some(key) => {
                    let size =
                        size.ok_or_else(|| Fault::violated("a snapshot batch has a size"))?;
                    (self.shop.milestone(key), size)
                }
                None => (self.begin_batch(transaction).await?, 0),
            };
            Ok(Plan {
                begin,
                target_end,
                interval_seconds: interval,
                ranges,
                latest_end: latest,
                batch,
                batch_size,
            })
        })
        .await
    }

    async fn begin_batch(&self, transaction: &TransactionOf<D>) -> Result<Milestone, Fault> {
        let batch = self.shop.create_milestone(transaction)?;
        self.records
            .batch_milestone()
            .set(transaction, batch.key())?;
        self.records.batch_size().set(transaction, &0)?;
        let dispatched = self
            .shop
            .completion_key(transaction, Completion::Joining(batch.clone()))
            .await?;
        self.records
            .batch_dispatched()
            .set(transaction, &dispatched)?;
        transaction.commit().await?;
        Ok(batch)
    }

    async fn read_dispatched(&self, now: &Cell<Version>) -> Result<Vec<KeyRange>, Fault> {
        self.transaction.reset()?;
        let map = self.records.dispatched_ranges();
        let end = map.key(&successor(LAST));
        let rows = self.shop.knobs().row_limit as usize;
        let mut boundaries = Vec::new();
        let mut rest = Some(Bytes::new());
        while let Some(begin) = rest {
            let range = KeyRange::new(map.key(&begin), end.clone()).map_err(Fault::genuine)?;
            let page = persevere(&self.transaction, &ACCESS, async |transaction| {
                let (page, (), version) = futures::try_join!(
                    map.page(transaction, &range, rows),
                    self.shop.keep_running(transaction, self.task),
                    self.shop.current_version(transaction),
                )?;
                now.set(version);
                Ok(page)
            })
            .await?;
            rest = match &page {
                Page::Last(_) => None,
                Page::Partial(entries) => {
                    self.transaction.reset()?;
                    entries.last().map(|entry| successor(&entry.key))
                }
            };
            boundaries.extend(page.into_entries());
        }
        boundaries
            .chunks(2)
            .map(|pair| match pair {
                [begin, end] if begin.value && !end.value => {
                    KeyRange::new(begin.key.clone(), end.key.clone()).map_err(Fault::genuine)
                }
                _ => Err(Fault::violated("dispatched ranges begin and end in turn")),
            })
            .collect()
    }

    async fn mark_dispatched(
        &self,
        shards: &mut Shards,
        dispatched: &[KeyRange],
    ) -> Result<(), Fault> {
        for range in dispatched {
            yielded(self.shop).await?;
            for coverage in shards.within(range) {
                *coverage = Coverage::Done;
                yielded(self.shop).await?;
            }
            yielded(self.shop).await?;
        }
        Ok(())
    }

    async fn skip_unwanted(&self, shards: &mut Shards, wanted: &Ranges) -> Result<(), Fault> {
        let Ranges(wanted) = wanted;
        match wanted.is_empty() {
            true => Ok(()),
            false => {
                let ends = wanted.iter().map(|range| range.end().clone());
                let begins = wanted.iter().map(|range| range.begin().clone());
                let gaps = std::iter::once(Bytes::new())
                    .chain(ends)
                    .zip(begins.chain([Bytes::from_static(LAST)]));
                for (begin, end) in gaps {
                    shards.skip(&KeyRange::new(begin, end).map_err(Fault::genuine)?);
                    yielded(self.shop).await?;
                }
                Ok(())
            }
        }
    }

    async fn count(&self, shards: &Shards) -> Result<Progress, Fault> {
        let mut progress = Progress {
            done: 0,
            pending: 0,
        };
        for coverage in shards.coverages() {
            match coverage {
                Coverage::Done => progress.done += 1,
                Coverage::Pending(_) => progress.pending += 1,
                Coverage::Skipped => {}
            }
            yielded(self.shop).await?;
        }
        Ok(progress)
    }

    fn schedule(&self, plan: &Plan, Version(now): Version, progress: Progress) -> Schedule {
        let knobs = self.shop.knobs();
        let all = progress.done + progress.pending;
        let planned = match self.shop.host().setting() {
            Setting::Simulated => {
                let share = plan.interval_seconds as f64 / SIMULATED_DISPATCHES;
                (now as f64 + knobs.versions_per_second as f64 * share) as i64
            }
            Setting::Real => now + knobs.versions_per_second * knobs.dispatch_seconds,
        };
        let next = match planned > plan.target_end.0 {
            true => now.max(plan.target_end.0),
            false => planned,
        };
        let interval = plan.target_end.0 - plan.begin.0;
        let elapsed = match interval > 0 {
            true => ((next - plan.begin.0) as f64 / interval as f64).min(1.0),
            false => 1.0,
        };
        let expected = (all as f64 * elapsed) as i64;
        let to_dispatch = (expected - progress.done).max(0);
        let normal = match interval {
            0 => 0,
            _ => ((next - now) as f64 / interval as f64 * all as f64) as i64,
        };
        Schedule {
            next: Version(next),
            expected,
            to_dispatch,
            behind: (to_dispatch + plan.batch_size - normal).max(0),
            elapsed,
        }
    }

    async fn dispatch(
        &self,
        mut board: Board,
        plan: &Plan,
        now: Version,
        mut progress: Progress,
        schedule: &Schedule,
    ) -> Result<Progress, Fault> {
        let host = self.shop.host();
        let mut left = schedule.to_dispatch;
        let mut size = plan.batch_size;
        while left > 0 {
            let most = match host.misbehaves(ODD_BATCH, Odds::Usual) {
                true => host.between(1..left + 1),
                false => self.shop.knobs().dispatched_tasks,
            };
            let mut ranges = Vec::new();
            while left > 0 && (ranges.len() as i64) < most && board.size() > 0 {
                let place = host.between(0..board.size() as i64) as usize;
                if let Some(range) = board.take_from(place)? {
                    ranges.push(range);
                    left -= 1;
                    progress.done += 1;
                    progress.pending -= 1;
                }
            }
            let batch = Batch {
                old_size: size,
                new_size: size + ranges.len() as i64,
                ranges,
            };
            self.transaction.reset()?;
            persevere(&self.transaction, &[], async |transaction| {
                self.add_tasks(transaction, plan, now, schedule, &batch)
                    .await
            })
            .await?;
            size = batch.new_size;
        }
        Ok(progress)
    }

    async fn add_tasks(
        &self,
        transaction: &TransactionOf<D>,
        plan: &Plan,
        now: Version,
        schedule: &Schedule,
        batch: &Batch,
    ) -> Result<(), Fault> {
        self.shop.host().report(
            unsigned(Severity::Info, c"FileBackupSnapshotDispatchAddingTasks")
                .repeated(Repetition::OncePerTwoSeconds)
                .detail(c"TasksToAdd", batch.ranges.len())
                .detail(c"NewBatchSize", batch.new_size),
        );
        ACCESS
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        let map = self.records.dispatched_ranges();
        let [begins, ends]: [Vec<_>; 2] = batch
            .ranges
            .iter()
            .map(|range| {
                let begin = transaction.property(&map.key(range.begin()));
                (begin, transaction.property(&map.key(range.end())))
            })
            .unzip::<_, _, Vec<_>, Vec<_>>()
            .into();
        let (size, _, _, ()) = futures::try_join!(
            self.records.batch_size().demand(transaction),
            futures::future::try_join_all(begins),
            futures::future::try_join_all(ends),
            self.shop.keep_running(transaction, self.task),
        )?;
        match size == batch.new_size {
            true => Ok(()),
            false if size == batch.old_size => {
                self.add_new_tasks(transaction, plan, now, schedule, batch)
                    .await
            }
            false => Err(Fault::violated("a snapshot batch has its old or new size")),
        }
    }

    async fn add_new_tasks(
        &self,
        transaction: &TransactionOf<D>,
        plan: &Plan,
        now: Version,
        schedule: &Schedule,
        batch: &Batch,
    ) -> Result<(), Fault> {
        let records = &self.records;
        records.batch_size().set(transaction, &batch.new_size)?;
        records
            .last_shards_behind()
            .set(transaction, &SHARDS_BEHIND.demand(self.task)?)?;
        let version = transaction.read_version().await?;
        records.last_dispatch().set(transaction, &version)?;
        let mut added = Vec::new();
        for range in &batch.ranges {
            self.extend_dispatched(transaction, range).await?;
            let window = schedule.next.0 - now.0;
            let at = (window > 0).then(|| {
                Version((now.0 as f64 + self.shop.host().uniform() * window as f64) as i64)
            });
            let order = RangeOrder {
                priority: plan.latest_end.map_or(Priority(1), |_| Priority::LOWEST),
                range: range.clone(),
                completion: Completion::Joining(plan.batch.clone()),
                at,
            };
            added.push(begin_range_order(self.shop, transaction, records, order));
            self.shop.host().report(
                unsigned(Severity::Info, c"FileBackupSnapshotRangeDispatched")
                    .repeated(Repetition::OncePerTwoSeconds)
                    .detail(c"BackupUID", records.job())
                    .detail(c"CurrentVersion", now.0)
                    .detail(c"ScheduledVersion", at.unwrap_or(crate::keys::INVALID).0)
                    .detail(c"BeginKey", Printable(range.begin()).to_string())
                    .detail(c"EndKey", Printable(range.end()).to_string()),
            );
        }
        futures::future::try_join_all(added).await?;
        transaction.commit().await
    }

    async fn extend_dispatched(
        &self,
        transaction: &TransactionOf<D>,
        range: &KeyRange,
    ) -> Result<(), Fault> {
        let map = self.records.dispatched_ranges();
        let [begin, end] = [range.begin(), range.end()].map(|key| map.entry(key));
        let own = [begin.key.clone(), end.key.clone()];
        let (before, after) = futures::try_join!(begin.get(transaction), end.get(transaction))?;
        let [begin, end] = own.map(crate::file::schema::Property::<bool>::at);
        match before {
            None => begin.set(transaction, &true),
            Some(false) => begin.clear(transaction),
            Some(true) => Err(Fault::violated("a range begins outside dispatched ranges")),
        }?;
        match after {
            None => end.set(transaction, &false),
            Some(true) => end.clear(transaction),
            Some(false) => Err(Fault::violated("a range ends outside dispatched ranges")),
        }
    }

    fn report_finished(
        &self,
        plan: &Plan,
        Version(now): Version,
        progress: Progress,
        started: Option<Instant>,
    ) {
        let event = unsigned(Severity::Info, c"FileBackupSnapshotDispatchFinished")
            .detail(c"BackupUID", self.records.job())
            .detail(c"AllShards", progress.done + progress.pending)
            .detail(c"ShardsDone", progress.done)
            .detail(c"ShardsNotDone", progress.pending)
            .detail(c"SnapshotBeginVersion", plan.begin.0)
            .detail(c"SnapshotTargetEndVersion", plan.target_end.0)
            .detail(c"CurrentVersion", now)
            .detail(c"SnapshotIntervalSeconds", plan.interval_seconds);
        let host = self.shop.host();
        host.report(match started {
            None => event,
            Some(started) => event.detail(c"DispatchTimeSeconds", started.elapsed().as_secs_f64()),
        });
    }

    fn report_schedule(
        &self,
        plan: &Plan,
        Version(now): Version,
        progress: Progress,
        schedule: &Schedule,
    ) {
        self.shop.host().report(
            unsigned(Severity::Info, c"FileBackupSnapshotDispatchStats")
                .detail(c"BackupUID", self.records.job())
                .detail(c"AllShards", progress.done + progress.pending)
                .detail(c"ShardsDone", progress.done)
                .detail(c"ShardsNotDone", progress.pending)
                .detail(c"ExpectedShardsDone", schedule.expected)
                .detail(c"ShardsToDispatch", schedule.to_dispatch)
                .detail(c"ShardsBehind", schedule.behind)
                .detail(c"SnapshotBeginVersion", plan.begin.0)
                .detail(c"SnapshotTargetEndVersion", plan.target_end.0)
                .detail(c"NextDispatchVersion", schedule.next.0)
                .detail(c"CurrentVersion", now)
                .detail(c"TimeElapsed", schedule.elapsed)
                .detail(c"SnapshotIntervalSeconds", plan.interval_seconds),
        );
    }
}

struct Batch {
    old_size: i64,
    new_size: i64,
    ranges: Vec<KeyRange>,
}

pub async fn finish<D: Depot>(
    shop: Shop<D>,
    transaction: TransactionOf<D>,
    task: D::Task,
) -> Result<(), Fault> {
    let records = BackupRecords::of_task(&task)?;
    let (batch, dispatched) = futures::try_join!(
        records.batch_milestone().demand(&transaction),
        records.batch_dispatched().demand(&transaction),
    )?;
    let [batch, dispatched] = [batch, dispatched].map(|key| shop.milestone(key));
    records.batch_milestone().clear(&transaction)?;
    records.batch_dispatched().clear(&transaction)?;
    records.batch_size().clear(&transaction)?;
    let behind = SHARDS_BEHIND.find(&task)?.unwrap_or(0);
    records.last_shards_behind().set(&transaction, &behind)?;
    let version = transaction.read_version().await?;
    records.last_dispatch().set(&transaction, &version)?;
    let completion = Completion::Signalling(shop.done(&task).key().clone());
    match FINISHED.find(&task)? {
        Some(true) => order_manifest(&shop, &transaction, &records, completion, batch).await?,
        _ => {
            let next = NEXT_DISPATCH.demand(&task)?;
            order_snapshot(
                &shop,
                &transaction,
                &records,
                completion,
                Some(batch),
                Some(next),
            )
            .await?
        }
    };
    shop.reach(dispatched, &transaction).await?;
    shop.finish(&transaction, &task)
}
