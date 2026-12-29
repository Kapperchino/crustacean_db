use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::{
    channel::Channel,
    database::{Database, Dialect, Privilege, Transaction},
};
use crustacean_blob::{boundary::Window, lineage::GranuleId};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::Operation,
    priority::Priority,
    promise::Promised,
};
use futures::{
    FutureExt,
    future::{Either, select},
    try_join,
};

use crate::{
    reading::{Layers, Sealed, read_granule},
    records::StoredFile,
    rows::RowPage,
    shelves::Files,
    worker::{
        desk::{Desk, Greeting, Place},
        granule::Granule,
        world::{
            Budget, Counter, Gauge, Latency, Manager, Notice, Pace, RowStream, Status, Switch,
            Work, World,
        },
        writing::{Occasion, Reservation, RowSource, Title, write_snapshot},
    },
};

const UNKNOWN: Version = Version(-1);
const ANSWER_PATIENCE: f64 = 1.0;
const SPLIT_PATIENCE: f64 = 10.0;
const JITTER: f64 = 0.8;
const UNSUSPICIOUS_RETRIES: usize = 10;
const EVERYTHING: &[Privilege] = &[
    Privilege::SystemKeys,
    Privilege::RawAccess,
    Privilege::FirstInLine,
    Privilege::LockAware,
];

impl RowSource for Channel<Result<RowPage, Fault>> {
    async fn next(&self) -> Result<RowPage, Fault> {
        Channel::next(self).await
    }
}

struct Streamed<R>(R);

impl<R: RowStream> RowSource for Streamed<R> {
    async fn next(&self) -> Result<RowPage, Fault> {
        self.0.next().await
    }
}

struct PendingCheck<W: World>(Rc<Desk<W>>);

impl<W: World> Drop for PendingCheck<W> {
    fn drop(&mut self) {
        self.0.world.shift(Gauge::PendingSplitChecks, -1);
    }
}

impl<W: World> Granule<W> {
    pub fn title(&self, granule: GranuleId) -> Title {
        Title {
            range: self.range.clone(),
            granule,
            stamp: self.original,
        }
    }

    fn status(&self, granule: GranuleId, notice: Notice) -> Status {
        Status {
            range: self.range.clone(),
            granule,
            notice,
            continued: self.continued.get(),
            original: self.original,
            since: self.history_since.get(),
            blocked: UNKNOWN,
            proposed_split: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reach {
    Unready,
    Ready,
    Settled,
}

impl<W: World> Desk<W> {
    async fn await_greeting(&self) -> Result<(), Fault> {
        while self.greeting.get() == Greeting::Awaited {
            self.manager.next_change().await?;
        }
        Ok(())
    }

    async fn reach_manager(&self, settled: impl Fn() -> Promised<()>) -> Result<Reach, Fault> {
        let mut reach = Reach::Unready;
        while reach == Reach::Unready {
            let manager = self.manager.get();
            let stirred = select(manager.ready(), self.manager.next_change());
            reach = match select(stirred, settled()).await {
                Either::Left((Either::Left((ready, _)), _)) => ready.map(|()| Reach::Ready)?,
                Either::Left((Either::Right((changed, _)), _)) => {
                    changed.map(|()| Reach::Unready)?
                }
                Either::Right((settled, _)) => settled.map(|()| Reach::Settled)?,
            };
        }
        Ok(reach)
    }

    async fn recover_from(&self, fault: Fault) -> Result<(), Fault> {
        match fault.code {
            ErrorCode::OPERATION_CANCELLED => Err(fault),
            ErrorCode::BROKEN_PROMISE => {
                self.world
                    .pause(self.knobs.spin_delay, Priority::DEFAULT_DELAY)
                    .await
            }
            _ => self.manager.next_change().await,
        }
    }
}

pub struct FirstSnapshot {
    pub file: StoredFile,
    pub pop: Operation<()>,
}

pub async fn first_snapshot<W: World>(
    desk: Rc<Desk<W>>,
    place: Place<W>,
    granule: Rc<Granule<W>>,
    id: GranuleId,
) -> Result<FirstSnapshot, Fault> {
    let world = &desk.world;
    world.take(Budget::InitialSnapshots, 1).await?;
    let _reservation = Reservation::new(desk.clone(), Budget::InitialSnapshots, 1);
    let transaction = world.database().begin(Dialect::ReadsItsWrites);
    let mut retries: usize = 0;
    let read = Cell::new(UNKNOWN);
    let writer = RefCell::new(None);
    let mut written = None;
    while written.is_none() {
        written = match dump(&desk, &place, &granule, id, &transaction, &read, &writer).await {
            Ok(file) => Some(file),
            Err(Fault::CANCELLED) => Err(Fault::CANCELLED)?,
            Err(fault) => {
                match fault.code {
                    ErrorCode::SERVER_OVERLOADED => {
                        world
                            .pause(desk.knobs.spin_delay, Priority::DEFAULT_DELAY)
                            .await
                    }
                    _ => transaction.recover(fault).await,
                }?;
                retries += 1;
                let severity = match retries < UNSUSPICIOUS_RETRIES {
                    true => Severity::Debug,
                    false => Severity::Warning,
                };
                world.report(
                    Event::new(severity, c"BlobGranuleInitialSnapshotRetry")
                        .because(fault)
                        .detail(c"Granule", &granule.range)
                        .detail(c"Count", retries),
                );
                None
            }
        };
    }
    let file = written.ok_or_else(|| Fault::violated("a first snapshot was written"))?;
    let pop = world.pop_feed(id, Version(file.version.0 + 1));
    Ok(FirstSnapshot { file, pop })
}

async fn dump<W: World>(
    desk: &Rc<Desk<W>>,
    place: &Place<W>,
    granule: &Rc<Granule<W>>,
    id: GranuleId,
    transaction: &Work<W>,
    read: &Cell<Version>,
    writer: &RefCell<Option<Eventual<StoredFile>>>,
) -> Result<StoredFile, Fault> {
    let world = &desk.world;
    EVERYTHING
        .iter()
        .try_for_each(|privilege| transaction.claim(*privilege))?;
    let version = transaction.read_version().await?;
    desk.note_grv(version);
    let former = read.replace(version);
    if former > version {
        Err(Fault::violated("read versions never decrease"))?;
    }
    let rows = world.new_rows();
    let writing = Eventual::launch(write_snapshot(
        desk.clone(),
        place.clone(),
        granule.title(id),
        version,
        Rc::new(Streamed(rows.clone())),
        Occasion::First,
    ));
    drop(writer.replace(Some(writing.clone())));
    let streamed = world.stream(transaction, &granule.range, &rows);
    let ((), file) = try_join!(streamed, writing.into_future())?;
    world.report(
        Event::new(Severity::Debug, c"BlobGranuleSnapshotFile")
            .detail(c"Granule", &granule.range)
            .detail(c"Version", version.0),
    );
    desk.risk_restart(9).await?;
    Ok(file)
}

async fn sealed<W: World>(desk: &Desk<W>, file: &StoredFile) -> Result<Sealed<W::Cipher>, Fault> {
    desk.confirm_note(file.cipher.as_ref())?;
    let cipher = match &file.cipher {
        Some(note) => {
            let keys = desk.known_keys(note).await?;
            Some(desk.world.cipher(&keys))
        }
        None => None,
    };
    Ok(Sealed {
        file: file.clone(),
        cipher,
    })
}

fn budget_for(files: &[Files], most: i64) -> Result<i64, Fault> {
    let bytes = files
        .iter()
        .map(|files| {
            let snapshot = files.latest_snapshot()?;
            let deltas = files.deltas_after(snapshot.version);
            match files.deltas.is_empty() {
                true => Err(Fault::violated("a compacted granule has delta files")),
                false => {
                    let deltas: i64 = deltas.iter().map(|delta| delta.length).sum();
                    Ok(snapshot.length + deltas)
                }
            }
        })
        .sum::<Result<i64, Fault>>()?;
    Ok((bytes * 2).min(most))
}

pub async fn compact<W: World>(
    desk: Rc<Desk<W>>,
    place: Place<W>,
    granule: Rc<Granule<W>>,
    id: GranuleId,
    sources: Vec<Files>,
    version: Version,
) -> Result<StoredFile, Fault> {
    let world = &desk.world;
    let budget = budget_for(&sources, desk.knobs.resnapshot_budget)?;
    world.take(Budget::Resnapshots, budget).await?;
    let _reservation = Reservation::new(desk.clone(), Budget::Resnapshots, budget);
    world
        .pause(0.0, Priority::BLOB_WORKER_UPDATE_STORAGE)
        .await?;
    let started = world.timer();
    let mut bytes = 0;
    let mut chunks = Vec::with_capacity(sources.len());
    for files in &sources {
        let snapshot = files.latest_snapshot()?;
        if snapshot.version >= version {
            Err(Fault::violated("a compaction moves forward"))?;
        }
        let base = sealed(&desk, snapshot).await?;
        bytes += snapshot.length;
        let mut reached = snapshot.version;
        let mut deltas = Vec::new();
        for delta in files.deltas_after(snapshot.version) {
            if reached < version {
                deltas.push(sealed(&desk, delta).await?);
                bytes += delta.length;
                reached = delta.version;
            }
        }
        if reached < version {
            Err(Fault::violated("delta files reach the compacted version"))?;
        }
        let layers = Layers {
            window: Window {
                since: Version(0),
                until: version,
            },
            snapshot: Some(base),
            deltas,
        };
        let (counting, connection) = (desk.clone(), place.clone());
        let range = granule.range.clone();
        chunks.push(Eventual::launch(async move {
            let started = || counting.world.count(Counter::Gets, 1);
            let zstd = counting.world.clone();
            read_granule(zstd, connection, layers, range, started).await
        }));
    }
    let rows: Rc<Channel<Result<RowPage, Fault>>> = Rc::default();
    let writing = Eventual::launch(write_snapshot(
        desk.clone(),
        place.clone(),
        granule.title(id),
        version,
        rows.clone(),
        Occasion::Compaction,
    ));
    for chunk in chunks {
        rows.send(Ok(chunk.await?));
    }
    world.count(Counter::CompactionBytes, bytes);
    rows.send(Err(Fault::genuine(ErrorCode::END_OF_STREAM)));
    let file = writing.await?;
    world.measure(Latency::Resnapshot, world.timer() - started);
    Ok(file)
}

async fn compact_own_files<W: World>(
    desk: Rc<Desk<W>>,
    place: Place<W>,
    granule: Rc<Granule<W>>,
    id: GranuleId,
    version: Version,
) -> Result<StoredFile, Fault> {
    let landed = || {
        let files = granule.files.borrow();
        files
            .deltas
            .last()
            .is_some_and(|last| last.version >= version)
    };
    while !landed() {
        desk.world
            .pause(desk.knobs.spin_delay, Priority::DEFAULT_DELAY)
            .await?;
    }
    let files = granule.files.borrow().clone();
    compact(desk, place, granule, id, vec![files], version).await
}

pub struct Recompaction {
    pub granule: GranuleId,
    pub versions: i64,
    pub last_delta: Eventual<StoredFile>,
}

pub async fn compact_with_permission<W: World>(
    desk: Rc<Desk<W>>,
    place: Place<W>,
    granule: Rc<Granule<W>>,
    recompaction: Recompaction,
) -> Result<StoredFile, Fault> {
    let world = &desk.world;
    let id = recompaction.granule;
    let version = recompaction.last_delta.clone().await?.version;
    desk.await_greeting().await?;
    world.pause(0.0, Priority::BLOB_WORKER_UPDATE_FDB).await?;
    let pending = PendingCheck(desk.clone());
    world.report(
        Event::new(Severity::Debug, c"BlobGranuleSnapshotCheck")
            .detail(c"Granule", &granule.range)
            .detail(c"Version", version.0),
    );
    granule.expect_resumption();
    let pace = match recompaction.versions <= desk.knobs.hot_versions {
        true => Pace::WriteHot,
        false => Pace::Usual,
    };
    let continued = granule.continued.get();
    let ask = || Status {
        continued,
        blocked: version,
        ..granule.status(id, Notice::Split(pace))
    };
    let mut resumed = false;
    while !resumed {
        desk.ask_until_sent(&granule, ask).await?;
        let stirred = select(desk.manager.next_change(), granule.resumption().promised());
        let patience =
            async { world.pause(ANSWER_PATIENCE, Priority::DEFAULT_DELAY).await }.boxed_local();
        resumed = match select(stirred, patience).await {
            Either::Left((Either::Left((changed, _)), _)) => changed.map(|()| false)?,
            Either::Left((Either::Right((answered, _)), _)) => answered.map(|()| true)?,
            Either::Right((waited, _)) => waited.map(|()| false)?,
        };
    }
    drop(pending);
    world.report(
        Event::new(Severity::Debug, c"BlobGranuleSnapshotFile")
            .detail(c"Granule", &granule.range)
            .detail(c"Version", granule.durable_delta.get().0),
    );
    compact_own_files(desk.clone(), place, granule.clone(), id, version).await
}

pub async fn compact_on_parent_feed<W: World>(
    desk: Rc<Desk<W>>,
    place: Place<W>,
    granule: Rc<Granule<W>>,
    recompaction: Recompaction,
) -> Result<StoredFile, Fault> {
    let version = recompaction.last_delta.clone().await?.version;
    desk.world
        .pause(0.0, Priority::BLOB_WORKER_UPDATE_FDB)
        .await?;
    desk.world.report(
        Event::new(Severity::Debug, c"BlobGranuleReSnapshotOldFeed")
            .detail(c"Granule", &granule.range)
            .detail(c"Version", version.0),
    );
    desk.world.count(Counter::ParentFeedSnapshots, 1);
    compact_own_files(desk.clone(), place, granule, recompaction.granule, version).await
}

impl<W: World> Desk<W> {
    async fn ask_until_sent(
        &self,
        granule: &Granule<W>,
        ask: impl Fn() -> Status,
    ) -> Result<(), Fault> {
        let mut sent = false;
        while !sent {
            let resumption = || granule.resumption().promised();
            let asked = match self.reach_manager(resumption).await {
                Ok(_) if granule.resumption().is_settled() => Ok(()),
                Ok(_) => self.manager.get().send(&ask()),
                Err(fault) => Err(fault),
            };
            sent = match asked {
                Ok(()) => true,
                Err(fault) => self.recover_from(fault).await.map(|()| false)?,
            };
        }
        Ok(())
    }
}

pub async fn ask_for_split<W: World>(
    desk: &Rc<Desk<W>>,
    title: &Title,
    proposed: Bytes,
) -> Result<(), Fault> {
    let status = Status {
        range: title.range.clone(),
        granule: title.granule,
        notice: Notice::TooBig,
        continued: title.stamp,
        original: title.stamp,
        since: UNKNOWN,
        blocked: UNKNOWN,
        proposed_split: Some(proposed),
    };
    desk.await_greeting().await?;
    let mut asking = true;
    while asking {
        let asked = async {
            desk.reach_manager(Promised::never).await?;
            desk.manager.get().send(&status)?;
            desk.risk_restart(10).await?;
            let patience = desk.world.pause(SPLIT_PATIENCE, Priority::DEFAULT_DELAY);
            match select(desk.manager.next_change(), patience).await {
                Either::Left((changed, _)) => changed?,
                Either::Right((waited, _)) => waited?,
            }
            desk.world.pause(0.0, Priority::DEFAULT_DELAY).await
        };
        asking = match asked.await {
            Ok(()) => true,
            Err(fault) => desk.recover_from(fault).await.map(|()| true)?,
        };
    }
    Ok(())
}

pub async fn nominate_for_merge<W: World>(
    desk: Rc<Desk<W>>,
    granule: Rc<Granule<W>>,
    id: GranuleId,
    settled: Eventual<()>,
) -> Result<(), Fault> {
    match desk.knobs.merging {
        Switch::Off => Ok(()),
        Switch::On => {
            settled.clone().await?;
            let world = &desk.world;
            let jitter = world.uniform() * JITTER * desk.knobs.merge_delay;
            world
                .pause(desk.knobs.merge_threshold + jitter, Priority::DEFAULT_DELAY)
                .await?;
            let mut nominating = true;
            while nominating {
                let load = world.load(&granule.range).await?;
                let busy = load.bytes >= desk.knobs.snapshot_file_bytes / 2
                    || load.written_per_ksec >= desk.knobs.least_shard_writes;
                nominating = match busy {
                    true => world
                        .pause_about(desk.knobs.merge_threshold / 2.0, Priority::DEFAULT_DELAY)
                        .await
                        .map(|()| true)?,
                    false => nominate(&desk, &granule, id).await.map(|()| true)?,
                };
            }
            Ok(())
        }
    }
}

async fn nominate<W: World>(
    desk: &Rc<Desk<W>>,
    granule: &Granule<W>,
    id: GranuleId,
) -> Result<(), Fault> {
    let world = &desk.world;
    desk.await_greeting().await?;
    let deadline = world.now() + desk.knobs.merge_threshold / 2.0;
    let mut nominating = true;
    while nominating {
        let nominated = async {
            let mut reach = Reach::Unready;
            while reach == Reach::Unready {
                let remaining = (deadline - world.now()).max(0.0);
                let expired = world.pause(remaining, Priority::DEFAULT_DELAY);
                let manager = desk.manager.get();
                let stirred = select(manager.ready(), desk.manager.next_change());
                reach = match select(expired, stirred).await {
                    Either::Left((expired, _)) => expired.map(|()| Reach::Settled)?,
                    Either::Right((Either::Left((ready, _)), _)) => ready.map(|()| Reach::Ready)?,
                    Either::Right((Either::Right((changed, _)), _)) => {
                        changed.map(|()| Reach::Unready)?
                    }
                };
            }
            match world.now() >= deadline {
                true => Ok(false),
                false => {
                    let status = granule.status(id, Notice::Mergeable);
                    desk.manager.get().send(&status)?;
                    desk.manager.next_change().await?;
                    world.pause(0.0, Priority::DEFAULT_DELAY).await?;
                    Ok(true)
                }
            }
        };
        nominating = match nominated.await {
            Ok(nominating) => nominating,
            Err(fault) => desk.recover_from(fault).await.map(|()| true)?,
        };
    }
    Ok(())
}
