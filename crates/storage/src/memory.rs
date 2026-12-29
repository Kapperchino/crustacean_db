use std::{
    cell::{Cell, RefCell},
    future::Future,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use futures::{
    FutureExt,
    future::{AbortHandle, abortable},
};

use crate::{
    batch::{Batch, Journaling},
    journal::{Arrival, Ending, Journal, RECORD_OVERHEAD, Reading},
    location::Location,
    record::Kind,
    replay::Replay,
    snapshot::{Compression, Pace, Replacement, Snapshot},
    table::{Change, Limits, Order, Scan, Table},
};
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
    promise::{Promise, Promised},
};

const QUEUED_CHANGE_BYTES: i64 = 40;
const REMINDER_SECONDS: f64 = 1.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogEnding {
    Exact,
    Ragged,
}

#[derive(Clone, Copy, Debug)]
pub struct Settings {
    pub memory_limit: i64,
    pub replacement_bytes: i64,
    pub refresh_interval: f64,
    pub journaling: Journaling,
    pub replacement: Replacement,
    pub ending: LogEnding,
    pub compression: Compression,
}

#[derive(Clone, Copy, Debug)]
pub struct Usage {
    pub available: i64,
    pub uncommitted: i64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Recovering,
    Ready,
    Closed,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scale {
    Incremental,
    Wholesale,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum History {
    Fresh,
    Committed,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Prepared {
    Unlogged,
    Logged,
}

struct Context<H> {
    host: H,
    journal: Journal,
    settings: Settings,
}

struct State {
    table: Table,
    queue: Vec<Change>,
    queued_bytes: i64,
    snapshot: Snapshot,
    phase: Phase,
    scale: Scale,
    history: History,
    journaling: Journaling,
    written: i64,
    allowance: i64,
    commit_overhead: i64,
    committed_bytes: i64,
    transaction_bytes: i64,
}

impl State {
    fn new(settings: &Settings) -> Self {
        Self {
            table: Table::default(),
            queue: Vec::new(),
            queued_bytes: 0,
            snapshot: Snapshot::new(settings.replacement, settings.compression),
            phase: Phase::Recovering,
            scale: Scale::Incremental,
            history: History::Fresh,
            journaling: settings.journaling,
            written: 0,
            allowance: 0,
            commit_overhead: 0,
            committed_bytes: 0,
            transaction_bytes: 0,
        }
    }

    fn uncommitted(&self) -> i64 {
        self.queued_bytes + self.transaction_bytes
    }

    fn available(&self, limit: i64) -> i64 {
        limit - self.table.bytes() - self.uncommitted()
    }

    fn change<H: Host>(&mut self, change: Change, context: &Context<H>) {
        match self.scale {
            Scale::Wholesale => self.table.apply(&change),
            Scale::Incremental => {
                self.queued_bytes += QUEUED_CHANGE_BYTES + change.payload();
                self.queue.push(change);
                if let (Phase::Ready, Journaling::On) = (self.phase, self.journaling) {
                    self.absorb(context);
                }
            }
        }
    }

    fn absorb<H: Host>(&mut self, context: &Context<H>) {
        self.transaction_bytes += self.queued_bytes;
        if 2 * self.transaction_bytes > self.committed_bytes {
            self.scale = Scale::Wholesale;
            context.host.report(
                Event::info(c"KVSMemSwitchingToLargeTransactionMode")
                    .detail(c"TransactionSize", self.transaction_bytes)
                    .detail(c"DataSize", self.committed_bytes),
            );
        }
        self.written += self.flush(context, Journaling::On);
    }

    fn flush<H: Host>(&mut self, context: &Context<H>, journaling: Journaling) -> i64 {
        let mut changes = std::mem::take(&mut self.queue);
        self.queued_bytes = 0;
        let batch = changes
            .iter()
            .fold(Batch::starting(journaling), |batch, change| {
                self.table.apply(change);
                let logged_to = match journaling {
                    Journaling::Off => batch.logged_to,
                    Journaling::On => context.journal.write_change(change),
                };
                batch.with(change, logged_to)
            });
        batch
            .alarm()
            .into_iter()
            .for_each(|event| context.host.report(event));
        changes.clear();
        self.queue = changes;
        batch.bytes
    }

    fn prepare<H: Host>(&mut self, context: &Context<H>) -> Prepared {
        if let (Journaling::On, Replacement::Underway, History::Committed) =
            (self.journaling, self.snapshot.replacement, self.history)
        {
            self.transaction_bytes += context.settings.replacement_bytes;
            self.written += context.settings.replacement_bytes;
            self.absorb(context);
        }
        match self.scale {
            Scale::Wholesale => self.write_whole(context),
            Scale::Incremental => self.write_changes(context),
        }
        match self.journaling {
            Journaling::Off => Prepared::Unlogged,
            Journaling::On => Prepared::Logged,
        }
    }

    fn write_whole<H: Host>(&mut self, context: &Context<H>) {
        let written = self.snapshot.write_whole(&self.table, &context.journal);
        context.host.report(written);
        self.written = self.allowance;
        self.commit_overhead = 0;
        match self.journaling {
            Journaling::Off => {}
            Journaling::On => {
                context.journal.mark(Kind::Commit);
            }
        }
    }

    fn write_changes<H: Host>(&mut self, context: &Context<H>) {
        let bytes = self.flush(context, self.journaling);
        let pending = bytes > 0 || self.written > self.allowance;
        match (self.journaling, pending) {
            (Journaling::Off, _) | (Journaling::On, false) => {}
            (Journaling::On, true) => {
                self.written += bytes + self.commit_overhead + RECORD_OVERHEAD;
                self.allowance = self.written;
                self.follow(context);
                context.journal.mark(Kind::Commit);
                self.commit_overhead = context.journal.commit_overhead();
            }
        }
    }

    fn follow<H: Host>(&mut self, context: &Context<H>) {
        self.snapshot
            .follow(&self.table, self.allowance, &context.journal)
            .into_iter()
            .for_each(|alarm| context.host.report(alarm));
    }

    fn settle(&mut self) -> Location {
        self.committed_bytes = self.table.bytes();
        self.transaction_bytes = 0;
        self.scale = Scale::Incremental;
        self.history = History::Committed;
        self.snapshot.ends.previous
    }
}

pub struct MemoryStore<H> {
    context: Context<H>,
    state: RefCell<State>,
    recovery: Promise<()>,
    background: Cell<Vec<AbortHandle>>,
}

impl<H: Host> MemoryStore<H> {
    pub fn open(host: H, journal: Journal, settings: Settings) -> Rc<Self> {
        let store = Rc::new(Self {
            state: RefCell::new(State::new(&settings)),
            context: Context {
                host,
                journal,
                settings,
            },
            recovery: Promise::default(),
            background: Cell::default(),
        });
        let recovering = store.clone();
        store.run_until_closed(async move {
            let outcome = recovering.recover().await;
            recovering.recovery.settle(outcome);
        });
        store.run_until_closed(store.clone().begin_snapshots());
        store.run_until_closed(store.clone().refresh_keys());
        store
    }

    pub fn recovered(&self) -> Promised<()> {
        self.recovery.promised()
    }

    pub fn usage(&self) -> Usage {
        let state = self.state.borrow();
        Usage {
            available: state.available(self.context.settings.memory_limit),
            uncommitted: state.uncommitted(),
        }
    }

    pub fn change(&self, change: Change) {
        if self.usage().available > 0 {
            self.state.borrow_mut().change(change, &self.context);
        }
    }

    pub fn get(&self, key: &[u8]) -> Option<Bytes> {
        self.state.borrow().table.get(key).cloned()
    }

    pub fn scan(&self, range: &KeyRange, limits: Limits, order: Order) -> Scan {
        self.state.borrow().table.scan(range, limits, order)
    }

    pub async fn commit(self: Rc<Self>) -> Result<(), Fault> {
        self.room().await?;
        self.recovered().await?;
        self.room().await?;
        self.commit_recovered().await
    }

    pub fn start_journaling(&self) {
        self.state.borrow_mut().journaling = Journaling::On;
    }

    pub fn resync(&self) {
        let mut state = self.state.borrow_mut();
        assert!(
            state.phase == Phase::Ready,
            "a store is resynced once recovered"
        );
        state.snapshot.restart();
        self.context.journal.mark(Kind::SnapshotAbort);
    }

    pub fn close(&self) {
        self.background
            .take()
            .iter()
            .for_each(|background| background.abort());
        if !self.recovery.is_settled() {
            self.report_failure(Fault::CANCELLED);
            self.recovery.settle(Err(Fault::CANCELLED));
        }
        self.state.borrow_mut().phase = Phase::Closed;
    }

    fn run_until_closed(&self, work: impl Future<Output = ()> + 'static) {
        let (work, handle) = abortable(work);
        let mut background = self.background.take();
        background.push(handle);
        self.background.set(background);
        self.context.host.spawn(work.map(|_| ()).boxed_local());
    }

    fn room(&self) -> Promised<()> {
        match self.usage().available > 0 {
            true => Promised::settled(Ok(())),
            false => {
                self.context
                    .host
                    .report(Event::error(c"KeyValueStoreMemory_OutOfSpace"));
                Promised::never()
            }
        }
    }

    fn commit_recovered(self: &Rc<Self>) -> Promised<()> {
        let prepared = self.state.borrow_mut().prepare(&self.context);
        match prepared {
            Prepared::Unlogged => Promised::settled(Ok(())),
            Prepared::Logged => {
                let commit = self.context.journal.commit();
                let obsolete = self.state.borrow_mut().settle();
                let (store, durable) = (self.clone(), commit.clone());
                self.context.host.spawn(Box::pin(async move {
                    if durable.await.is_ok() {
                        store.discard(obsolete);
                    }
                }));
                commit
            }
        }
    }

    fn discard(&self, obsolete: Location) {
        let phase = self.state.borrow().phase;
        match phase {
            Phase::Closed => {}
            Phase::Recovering | Phase::Ready => self.context.journal.pop(obsolete),
        }
    }

    async fn begin_snapshots(self: Rc<Self>) {
        if self.recovered().await.is_ok() {
            let mut state = self.state.borrow_mut();
            self.context.host.report(
                Event::info(c"KVSMemStartingSnapshot").detail(c"StartKey", &state.snapshot.resume),
            );
            state.snapshot.pace = Pace::Following;
            state.follow(&self.context);
        }
    }

    async fn refresh_keys(self: Rc<Self>) {
        if let Some(vault) = self.context.journal.vault() {
            let interval = self.context.settings.refresh_interval;
            while vault.refresh().await.is_ok() {
                let _rested = self
                    .context
                    .host
                    .pause(interval, Priority::DEFAULT_DELAY)
                    .await;
            }
        }
    }

    async fn recover(&self) -> Result<(), Fault> {
        let mut resume = Bytes::new();
        let mut outcome = self.attempt_recovery(&mut resume).await;
        while outcome.is_err_and(|fault| fault.code == ErrorCode::DISK_ADAPTER_RESET) {
            self.state.borrow_mut().table = Table::default();
            outcome = self.attempt_recovery(&mut resume).await;
        }
        outcome
    }

    async fn attempt_recovery(&self, resume: &mut Bytes) -> Result<(), Fault> {
        asserting(self.replay(resume))
            .await
            .inspect_err(|fault| self.report_failure(*fault))
    }

    fn report_failure(&self, fault: Fault) {
        let severity = match fault.code {
            ErrorCode::OPERATION_CANCELLED
            | ErrorCode::FILE_NOT_FOUND
            | ErrorCode::DISK_ADAPTER_RESET => Severity::Info,
            _ => Severity::Error,
        };
        self.context
            .host
            .report(Event::new(severity, c"ErrorDuringRecovery").because(fault));
    }

    async fn replay(&self, resume: &mut Bytes) -> Result<(), Fault> {
        let Context { host, journal, .. } = &self.context;
        let started = host.now();
        let mut replay = Replay::starting_at(journal.next_read(), resume.clone());
        let mut reminder = host.pause(REMINDER_SECONDS, Priority::DEFAULT_DELAY);
        host.report(Event::info(c"KVSMemRecoveryStarted").detail(
            c"SnapshotEndLocation",
            replay.snapshot_end().in_epoch_zero(),
        ));
        let mut reading = journal.read().await?;
        while let Reading::Continue(arrival) = reading {
            self.accept(arrival, &mut replay)?;
            resume.clone_from(&replay.committed().resume);
            if (&mut reminder).now_or_never().is_some() {
                host.report(
                    replay
                        .tallied(Event::info(c"KVSMemRecoveryLogSnap"))
                        .detail(c"EndsAt", journal.next_read().in_epoch_zero()),
                );
                reminder = host.pause(REMINDER_SECONDS, Priority::DEFAULT_DELAY);
            }
            if let Some(turn) = host.give_way(Priority::DEFAULT_YIELD) {
                turn.await?;
            }
            reading = journal.read().await?;
        }
        let ending = reading
            .break_value()
            .ok_or_else(|| Fault::violated("the log was read to its end"))?;
        self.mend(&ending, &replay)?;
        journal.mark(Kind::Rollback);
        self.adopt(&replay);
        host.report(
            replay
                .tallied(Event::info(c"KVSMemRecovered"))
                .detail(c"TimeTaken", host.now() - started),
        );
        if let Some(vault) = journal.vault() {
            vault.refresh().await?;
        }
        let mut state = self.state.borrow_mut();
        state.absorb(&self.context);
        state.phase = Phase::Ready;
        Ok(())
    }

    fn accept(&self, arrival: Arrival, replay: &mut Replay) -> Result<(), Fault> {
        let end = self.context.journal.next_read();
        let event = match arrival {
            Arrival::Record(record) => {
                replay.accept(record, end, &mut self.state.borrow_mut().table)?
            }
            Arrival::Filler(filler) => Some(
                Event::info(c"KVSMemRecoverySkippedZeroFill")
                    .detail(c"PayloadSize", filler.bytes)
                    .detail(c"ExpectedSize", filler.header.payload() + 1)
                    .detail(c"OpCode", i64::from(filler.header.code()))
                    .detail(c"EndsAt", end.in_epoch_zero()),
            ),
        };
        event
            .into_iter()
            .for_each(|event| self.context.host.report(event));
        Ok(())
    }

    fn mend(&self, ending: &Ending, replay: &Replay) -> Result<(), Fault> {
        let Context {
            host,
            journal,
            settings,
        } = &self.context;
        let reason = match &ending.header {
            None => "Non-header sized data read",
            Some(_) => "data specified by header does not exist",
        };
        let summary = Event::info(c"KVSMemRecoveryComplete")
            .detail(c"Reason", reason)
            .detail(c"DataSize", ending.read)
            .detail(c"ZeroFillSize", ending.missing)
            .detail(
                c"SnapshotEndLocation",
                replay.snapshot_end().in_epoch_zero(),
            );
        let located = match &ending.header {
            None => summary,
            Some(header) => summary.detail(c"OpCode", i64::from(header.code())),
        };
        host.report(located.detail(c"NextReadLoc", journal.next_read().in_epoch_zero()));
        match (ending.missing, settings.ending) {
            (0, _) => Ok(()),
            (_, LogEnding::Exact) => {
                host.report(Event::error(c"KVSMemExpectedExact"));
                Err(Fault::violated("the log ends with a whole record"))
            }
            (missing, LogEnding::Ragged) => {
                journal.fill(missing);
                Ok(())
            }
        }
    }

    fn adopt(&self, replay: &Replay) {
        let mut state = self.state.borrow_mut();
        let marks = replay.committed().clone();
        state.snapshot.ends = marks.ends;
        state.snapshot.resume = marks.resume;
        state.committed_bytes = state.table.bytes();
    }
}
