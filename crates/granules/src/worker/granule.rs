use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_blob::{
    evaluation::Stamp,
    lineage::{GranuleId, Record},
    reading::{Catchup, Frontier, Wait},
    updater::{Progress, Trigger},
};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    notified::Notified,
    priority::Priority,
    promise::Promise,
    trigger::Watched,
};
use futures::{
    FutureExt,
    future::{Either, pending, select},
};

use crate::{
    shelves::Files,
    worker::world::{Chunk, Feed, Knobs, Recent, Switch, World},
};

const RETRY_FEED: f64 = 0.05;
const URGENT: f64 = 1.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Candidacy {
    Unnoticed,
    Noticed,
}

#[derive(Clone, Debug)]
pub struct Split {
    pub parent: GranuleId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Snapshotting {
    Needed,
    Unneeded,
}

#[derive(Clone, Debug)]
pub struct Opened {
    pub granule: GranuleId,
    pub feed_since: Version,
    pub durable: Option<Version>,
    pub parent: Option<Split>,
    pub snapshotting: Snapshotting,
    pub sources: Vec<Files>,
    pub existing: Option<Files>,
    pub history: Option<Record>,
}

pub struct Granule<W: World> {
    pub range: KeyRange,
    pub original: Stamp,
    pub continued: Cell<Stamp>,
    pub files: RefCell<Files>,
    pub recent: RefCell<Vec<Recent<W>>>,
    pub progress: Cell<Progress>,
    pub durable_delta: Notified<Version>,
    pub durable_snapshot: Notified<Version>,
    pub first_snapshot: Cell<Version>,
    pub history_since: Cell<Version>,
    pub feed: Watched<Option<W::Feed>>,
    pub cancelled: Promise<()>,
    pub readable: Promise<()>,
    pub history_loaded: Promise<()>,
    flush_demand: RefCell<Rc<Notified<Version>>>,
    resumed: RefCell<Promise<()>>,
    hastened: RefCell<Promise<()>>,
    read_bytes: Cell<i64>,
    candidacy: Cell<Candidacy>,
}

const NEVER_WRITTEN: Version = Version(-1);

impl<W: World> Granule<W> {
    pub fn new(range: KeyRange, stamp: Stamp) -> Self {
        Self {
            range,
            original: stamp,
            continued: Cell::new(stamp),
            files: RefCell::default(),
            recent: RefCell::default(),
            progress: Cell::new(Progress {
                compact_after: NEVER_WRITTEN,
                ..Progress::default()
            }),
            durable_delta: Notified::new(Version(0)),
            durable_snapshot: Notified::new(Version(0)),
            first_snapshot: Cell::new(NEVER_WRITTEN),
            history_since: Cell::new(NEVER_WRITTEN),
            feed: Watched::new(None),
            cancelled: Promise::default(),
            readable: Promise::default(),
            history_loaded: Promise::default(),
            flush_demand: RefCell::new(Rc::new(Notified::new(Version(0)))),
            resumed: RefCell::default(),
            hastened: RefCell::default(),
            read_bytes: Cell::new(0),
            candidacy: Cell::new(Candidacy::Unnoticed),
        }
    }

    pub fn is_active(&self) -> bool {
        !self.cancelled.is_settled()
    }

    pub fn cancel(&self) {
        self.cancelled.settle(Ok(()));
    }

    pub fn revise<T>(&self, change: impl FnOnce(&mut Progress) -> T) -> T {
        let mut progress = self.progress.get();
        let result = change(&mut progress);
        self.progress.set(progress);
        result
    }

    pub fn resumption(&self) -> Promise<()> {
        self.resumed.borrow().clone()
    }

    pub fn expect_resumption(&self) {
        self.resumed.replace(Promise::default());
    }

    pub fn resume(&self) {
        let resumed = self.resumption();
        resumed.settle(Ok(()));
    }

    pub fn haste(&self) -> Promise<()> {
        self.hastened.borrow().clone()
    }

    pub fn trigger(&self) -> Trigger {
        match self.hastened.borrow().is_settled() {
            true => Trigger::ReadDriven,
            false => Trigger::Idle,
        }
    }

    pub fn flush_demand(&self) -> Rc<Notified<Version>> {
        self.flush_demand.borrow().clone()
    }

    pub fn forget_flush_demands(&self) {
        self.flush_demand
            .replace(Rc::new(Notified::new(Version(0))));
    }

    pub fn reset_reads(&self) {
        self.candidacy.set(Candidacy::Unnoticed);
        self.read_bytes.set(0);
        self.hastened.replace(Promise::default());
    }

    fn written_bytes(&self) -> i64 {
        let progress = self.progress.get();
        (progress.buffered_bytes + progress.new_file_bytes) as i64
    }

    pub fn read_weight(&self, knobs: &Knobs) -> f64 {
        let snapshot = self
            .files
            .borrow()
            .snapshots
            .last()
            .map_or(0, |snapshot| snapshot.length);
        let written = snapshot.max(knobs.snapshot_file_bytes / 2) + self.written_bytes();
        self.read_bytes.get() as f64 / (written * knobs.read_factor) as f64
    }

    pub fn is_read_heavy(&self, knobs: &Knobs) -> bool {
        let written = self.written_bytes();
        written > 0 && written * knobs.read_factor < self.read_bytes.get()
    }

    fn is_snapshot_settled(&self) -> bool {
        self.progress.get().pending_snapshot == self.durable_snapshot.get()
    }

    pub fn urgency(&self, knobs: &Knobs) -> Option<f64> {
        let ready = self.is_active()
            && self.candidacy.get() == Candidacy::Noticed
            && self.is_read_heavy(knobs)
            && !self.hastened.borrow().is_settled()
            && self.is_snapshot_settled();
        ready
            .then(|| self.read_weight(knobs))
            .filter(|weight| *weight > URGENT)
    }

    pub fn note_read<B>(&self, knobs: &Knobs, read: Version, chunk: &Chunk<B>) -> Candidacy {
        let snapshot = self.progress.get().pending_snapshot;
        let counts = knobs.read_driven == Switch::On
            && chunk.snapshot.is_some()
            && self.is_snapshot_settled()
            && read > snapshot
            && !(chunk.recent.is_empty() && chunk.deltas.is_empty());
        match counts {
            false => Candidacy::Unnoticed,
            true => {
                let recent: usize = chunk.recent.iter().map(|delta| delta.logical_bytes).sum();
                let stored: i64 = chunk
                    .deltas
                    .iter()
                    .filter(|delta| delta.file.version > snapshot)
                    .map(|delta| delta.file.length)
                    .sum();
                self.read_bytes
                    .set(self.read_bytes.get() + recent as i64 + stored);
                let heavy = self.is_read_heavy(knobs) && self.read_weight(knobs) > URGENT;
                match (self.candidacy.get(), heavy) {
                    (Candidacy::Unnoticed, true) => {
                        self.candidacy.set(Candidacy::Noticed);
                        Candidacy::Noticed
                    }
                    _ => Candidacy::Unnoticed,
                }
            }
        }
    }

    fn frontier(&self, feed: &W::Feed) -> Frontier {
        let progress = self.progress.get();
        Frontier {
            streamed: feed.version(),
            pending_delta: progress.pending_delta,
            durable_delta: self.durable_delta.get(),
            pending_snapshot: progress.pending_snapshot,
            durable_snapshot: self.durable_snapshot.get(),
        }
    }

    fn catching_up(&self, wait: Wait, feed: &W::Feed) -> Option<Operation<()>> {
        match wait {
            Wait::Nothing => None,
            Wait::Stream(version) => Some(feed.at_least(version)),
            Wait::Delta(version) => Some(self.durable_delta.at_least(version).boxed_local()),
            Wait::Snapshot(version) => Some(self.durable_snapshot.at_least(version).boxed_local()),
        }
    }

    pub async fn catch_up(self: Rc<Self>, read: Version) -> Result<(), Fault> {
        let mut catchup = Catchup::new(read);
        let mut waiting = self.next_wait(&mut catchup)?;
        while let Some(wait) = waiting {
            wait.await?;
            waiting = self.next_wait(&mut catchup)?;
        }
        Ok(())
    }

    fn next_wait(&self, catchup: &mut Catchup) -> Result<Option<Operation<()>>, Fault> {
        let feed = self
            .feed
            .get()
            .ok_or_else(|| Fault::violated("a readable granule follows a feed"))?;
        let wait = catchup.next(&self.frontier(&feed));
        Ok(self.catching_up(wait, &feed))
    }

    fn streamed(&self, version: Version) -> Operation<()> {
        self.feed
            .get()
            .map_or_else(|| pending().boxed_local(), |feed| feed.at_least(version))
    }

    pub async fn wait_for_feed(&self, host: &impl Host, version: Version) -> Result<(), Fault> {
        let mut reached = false;
        while !reached {
            let streamed = self.streamed(version);
            let changed = self.feed.next_change();
            let outcome = match select(streamed, changed).await {
                Either::Left((streamed, _)) => streamed.map(|()| true),
                Either::Right((changed, _)) => changed.map(|()| false),
            };
            reached = match outcome {
                Ok(reached) => reached,
                Err(fault)
                    if fault == Fault::CANCELLED || fault.code == ErrorCode::CHANGE_FEED_POPPED =>
                {
                    Err(fault)?
                }
                Err(_) => {
                    host.pause(RETRY_FEED, Priority::DEFAULT_DELAY).await?;
                    false
                }
            };
        }
        host.pause(0.0, Priority::BLOB_WORKER_READ_CHANGE_FEED)
            .await
    }

    pub async fn wait_until_cancelled_or_streamed(
        &self,
        version: Version,
    ) -> Result<Streaming, Fault> {
        let mut streaming = Streaming::Behind;
        while streaming == Streaming::Behind {
            let streamed = select(self.streamed(version), self.feed.next_change());
            streaming = match select(streamed, self.cancelled.promised()).await {
                Either::Left((Either::Left((streamed, _)), _)) => {
                    streamed.map(|()| Streaming::Reached)?
                }
                Either::Left((Either::Right((changed, _)), _)) => {
                    changed.map(|()| Streaming::Behind)?
                }
                Either::Right((cancelled, _)) => cancelled.map(|()| Streaming::Cancelled)?,
            };
        }
        Ok(streaming)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Streaming {
    Behind,
    Reached,
    Cancelled,
}
