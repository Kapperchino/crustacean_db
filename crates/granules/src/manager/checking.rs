use std::{collections::BTreeSet, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Privilege, Row, Rows, Transaction, persevere},
    file::timekeeping::{epochs_of, version_at},
    local_time::LocalTime,
};
use crustacean_blob::{boundary::Window, workforce::WorkerId};
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    tuple::{integer, of_integer},
    version::Version,
};
use crustacean_management::office::Office;
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::Setting,
    priority::Priority,
};
use futures::{
    future::{Either, select},
    try_join,
};

use crate::{
    depot::Opener,
    manager::{
        desk::{Desk, Mode, SYSTEM_WRITER},
        ledger::LAST_FLUSH,
        world::{Archive, Counter, Gauge, Keeping, World},
    },
    manifest::{Issue, Shelf},
    migrating::{log_folder, user_keys},
    reading::read_chunk,
    rows::ROW_BYTES,
    text::described,
    worker::world::Switch,
};

const DOUBT_REST: f64 = 0.5;
const TRIES: usize = 10;
const IDLE_REST: f64 = 60.0;
const MOVE_REST: f64 = 30.0;
const RAW_READER: &[Privilege] = &[Privilege::RawAccess];
const LAWFUL_WRITER: &[Privilege] = &[
    Privilege::FirstInLine,
    Privilege::SystemKeys,
    Privilege::LockAware,
];

struct Snapshot {
    rows: Vec<Row>,
    version: Version,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Placed {
    range: KeyRange,
    owner: WorkerId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Truncation {
    Continuing,
    Pointless,
}

impl<W: World> Desk<W> {
    fn random_granule(&self) -> Result<Placed, Fault> {
        let count = self.ask(|manager| manager.granules());
        let index = self.world.between(0..count as i64) as usize;
        self.ask(|manager| {
            manager.granule(index).map(|tile| Placed {
                range: tile.range.clone(),
                owner: *tile.value,
            })
        })
        .ok_or_else(|| Fault::violated("a chosen granule exists"))
    }

    async fn read_consistently(&self, range: &KeyRange) -> Result<Snapshot, Fault> {
        let transaction = self.world.database().begin(Dialect::Native);
        let mut read: Option<Snapshot> = None;
        let mut remaining = Some(range.clone());
        while let Some(wanted) = remaining {
            let page = persevere(&transaction, RAW_READER, async |transaction| {
                self.world.bypass_cache(transaction)?;
                let rows = transaction.scan(&wanted, self.knobs.many).await?;
                Ok((rows, transaction.read_version().await?))
            })
            .await?;
            let (rows, version) = page;
            let consistent = read.as_ref().is_none_or(|read| read.version == version);
            remaining = match (consistent, &rows) {
                (false, _) => Some(range.clone()),
                (true, Rows::Limited(rows)) => {
                    rows.last().map(|last| wanted.since(&successor(&last.key)))
                }
                (true, Rows::Complete(_)) => None,
            };
            match consistent {
                true => {
                    let known = read.take().map_or_else(Vec::new, |read| read.rows);
                    read = Some(Snapshot {
                        rows: known.into_iter().chain(rows.every()).collect(),
                        version,
                    });
                }
                false => {
                    read = None;
                    transaction.reset()?;
                }
            }
        }
        read.ok_or_else(|| Fault::violated("a range was read"))
    }

    async fn read_chunks(
        &self,
        range: &KeyRange,
        version: Version,
    ) -> Result<Vec<W::Chunk>, Fault> {
        let transaction = self.world.database().begin(Dialect::Native);
        persevere(&transaction, &[], async |transaction| {
            self.world.chunks(transaction, range, version).await
        })
        .await
    }

    async fn check(self: Rc<Self>, range: KeyRange) -> Result<i64, Fault> {
        let database = self.read_consistently(&range).await?;
        let place = self.place_of(&range).await?;
        let version = database.version;
        let mut stored = Vec::new();
        for chunk in self.read_chunks(&range, version).await? {
            let window = Window {
                since: Version(0),
                until: version,
            };
            let page = read_chunk(self.world.clone(), place.clone(), &chunk, &range, window);
            stored.extend(page.await?.iter().map(|row| Row {
                key: Bytes::copy_from_slice(row.key),
                value: Bytes::copy_from_slice(row.value),
            }));
        }
        if database.rows != stored {
            self.world.report(
                Event::error(c"GranuleMismatch")
                    .unnamed()
                    .detail(c"RangeStart", range.begin())
                    .detail(c"RangeEnd", range.end())
                    .detail(c"Version", version.0)
                    .detail(c"FDBSize", database.rows.len())
                    .detail(c"BlobSize", stored.len()),
            );
            self.world.count(Counter::Mismatches, 1);
        }
        let bytes: usize = database
            .rows
            .iter()
            .map(|row| ROW_BYTES + row.key.len() + row.value.len())
            .sum();
        self.world.count(Counter::GranulesChecked, 1);
        self.world
            .count(Counter::RowsChecked, database.rows.len() as i64);
        self.world.count(Counter::BytesChecked, bytes as i64);
        Ok(bytes as i64)
    }

    async fn check_in_time(self: &Rc<Self>, range: KeyRange) -> Result<i64, Fault> {
        let checked = Eventual::launch(self.clone().check(range));
        let late = self
            .world
            .pause(self.knobs.check_timeout, Priority::DEFAULT_DELAY);
        let bytes = match select(checked.into_future(), late).await {
            Either::Left((bytes, _)) => bytes.map(Some),
            Either::Right((late, _)) => late.map(|()| None),
        };
        let usual = self.knobs.snapshot_bytes;
        match bytes {
            Ok(Some(bytes)) => Ok(bytes),
            Ok(None) => {
                self.world.count(Counter::CheckTimeouts, 1);
                Ok(usual)
            }
            Err(Fault::CANCELLED) => Err(Fault::CANCELLED),
            Err(fault) => {
                let event = Event::new(Severity::Warning, c"BGCCError").because(fault);
                self.world.report(event.detail(c"Epoch", self.epoch.get()));
                self.world.count(Counter::CheckErrors, 1);
                Ok(usual)
            }
        }
    }

    fn some_granule(&self) -> Result<Option<KeyRange>, Fault> {
        let mut chosen = None;
        let mut tries = TRIES;
        while chosen.is_none() && tries > 0 {
            tries -= 1;
            let granule = self.random_granule()?;
            chosen = Some(granule)
                .filter(|granule| granule.owner != WorkerId::NOBODY)
                .map(|granule| granule.range);
        }
        Ok(chosen)
    }

    fn is_hurried(&self) -> bool {
        self.world.setting() == Setting::Simulated && self.world.is_hurried()
    }

    fn should_dump(&self) -> bool {
        self.world.dumping() == Switch::On
            && self.mode.get() != Mode::Restoring
            && !self
                .ask(|manager| manager.territory.within(&user_keys()))
                .is_empty()
    }

    async fn last_flush(&self) -> Result<i64, Fault> {
        let transaction = self.world.database().begin(Dialect::Native);
        let stored = persevere(&transaction, LAWFUL_WRITER, async |transaction| {
            transaction.property(LAST_FLUSH).await
        })
        .await?;
        match stored {
            None => Ok(0),
            Some(stored) => {
                integer(&stored).ok_or_else(|| Fault::violated("a stored number is readable"))
            }
        }
    }

    async fn note_flush(&self) -> Result<(), Fault> {
        let transaction = self.world.database().begin(Dialect::Native);
        persevere(&transaction, LAWFUL_WRITER, async |transaction| {
            let moment = of_integer(self.world.now() as i64);
            transaction.set(LAST_FLUSH, &moment)?;
            transaction.commit().await
        })
        .await
    }

    fn mention(&self, event: Event) -> Truncation {
        self.world.report(event);
        Truncation::Pointless
    }

    async fn truncate(&self) -> Result<Truncation, Fault> {
        let world = &self.world;
        let plain = |kind| Event::info(kind).unnamed();
        let skipped = c"SkipBlobGranulesFlush";
        let last = self.last_flush().await?;
        match world.now() - last as f64 > self.knobs.log_retention {
            false => Ok(self.mention(plain(skipped).detail(c"LastFlushTs", last))),
            true => {
                let folder = log_folder(world, self.knobs.logs.clone()).await?;
                let logs = world.archive(&folder)?;
                match logs.latest().await? {
                    None => Ok(self.mention(plain(skipped).detail(c"LogUrl", &folder))),
                    Some(end) => self.truncate_until(&logs, end).await,
                }
            }
        }
    }

    async fn truncate_until(&self, logs: &W::Archive, end: Version) -> Result<Truncation, Fault> {
        let world = &self.world;
        let plain = |kind| Event::info(kind).unnamed();
        world.report(plain(c"DescribedMutationLogs").detail(c"LogEndVersion", end.0));
        self.flush_everything(&user_keys(), end).await?;
        self.note_flush().await?;
        world.gauge(Gauge::LastFlush, end.0);
        world.report(plain(c"FlushedBlobGranules").detail(c"FlushVersion", end.0));
        let transaction = world.database().begin(Dialect::ReadsItsWrites);
        let speed = world.office().limits().versions_per_second as i64;
        let epochs = epochs_of(world, &transaction, end, speed).await?;
        drop(transaction);
        let skipped = c"SkipMutationLogTruncation";
        let kept = epochs.map(|epochs| (epochs as f64 - self.knobs.log_retention) as i64);
        match kept {
            None => Ok(self.mention(plain(skipped).detail(c"LogEndVersion", end.0))),
            Some(epochs) if epochs <= 0 => {
                Ok(self.mention(plain(skipped).detail(c"Epochs", epochs)))
            }
            Some(epochs) => {
                let version = version_at(world.database(), epochs, speed).await?;
                logs.expire(version).await?;
                world.gauge(Gauge::LastTruncation, version.0);
                world.report(
                    plain(c"TruncateMutationLogs")
                        .detail(c"Version", version.0)
                        .detail(c"Timestamp", LocalTime(epochs).to_string()),
                );
                Ok(Truncation::Continuing)
            }
        }
    }
}

pub async fn check_locks<W: World>(desk: Rc<Desk<W>>) -> Result<(), Fault> {
    let world = &desk.world;
    let mut trusted = true;
    while trusted {
        desk.lock_doubted().promised().await?;
        world.pause(DOUBT_REST, Priority::DEFAULT_DELAY).await?;
        let transaction = world.database().begin(Dialect::ReadsItsWrites);
        let conflicts = |fault: &Fault| fault.code == ErrorCode::GRANULE_ASSIGNMENT_CONFLICT;
        let checked = persevere(&transaction, SYSTEM_WRITER, async |transaction| {
            let checked = async {
                desk.check_lock(transaction).await?;
                transaction.commit().await
            };
            match checked.await {
                Ok(()) => Ok(true),
                Err(fault) if conflicts(&fault) => Ok(false),
                Err(fault) => Err(fault),
            }
        });
        trusted = checked.await?;
        match trusted {
            true => desk.trust_lock(),
            false => desk.step_down(),
        }
    }
    Ok(())
}

pub async fn check_consistency<W: World>(desk: Rc<Desk<W>>) -> Result<(), Fault> {
    let world = &desk.world;
    world.start_check_limit();
    while !desk.is_hurried() {
        let deserted = desk.peers.borrow().is_empty();
        match deserted {
            true => world.pause(IDLE_REST, Priority::DEFAULT_DELAY),
            false => {
                let bytes = match desk.some_granule()? {
                    Some(range) => desk.check_in_time(range).await?,
                    None => desk.knobs.snapshot_bytes,
                };
                let allowed = world.allowance(bytes);
                let spaced = world.pause(desk.knobs.check_spacing, Priority::DEFAULT_DELAY);
                Box::pin(async { try_join!(allowed, spaced).map(|_| ()) })
            }
        }
        .await?;
    }
    Ok(())
}

pub async fn move_granules<W: World>(desk: Rc<Desk<W>>) -> Result<(), Fault> {
    let world = &desk.world;
    let mut moved = BTreeSet::new();
    match world.setting() {
        Setting::Simulated => Ok(()),
        Setting::Real => Err(Fault::violated("granules move at random in simulation")),
    }?;
    world.pause(MOVE_REST, Priority::DEFAULT_DELAY).await?;
    while !world.is_hurried() {
        let mut tries = match desk.peers.borrow().len() > 1 {
            true => TRIES,
            false => 0,
        };
        while tries > 0 {
            tries -= 1;
            let granule = desk.random_granule()?;
            let range = &granule.range;
            if granule.owner != WorkerId::NOBODY && moved.insert(described(range)) {
                desk.revoke(range, Keeping::Kept)?;
                desk.assign(range, None)?;
                tries = 0;
            }
        }
        world.pause(MOVE_REST, Priority::DEFAULT_DELAY).await?;
    }
    Ok(())
}

pub async fn truncate_logs<W: World>(desk: Rc<Desk<W>>) -> Result<(), Fault> {
    let world = &desk.world;
    let mut truncation = Truncation::Continuing;
    while truncation == Truncation::Continuing {
        world
            .pause(desk.knobs.dump_spacing, Priority::DEFAULT_DELAY)
            .await?;
        if desk.should_dump() {
            truncation = desk.truncate().await.unwrap_or_else(|fault| {
                let event = Event::info(c"TruncateMutationLogsError").unnamed();
                world.report(event.because(fault));
                Truncation::Continuing
            });
        }
    }
    Ok(())
}

pub async fn dump_manifests<W: World>(desk: Rc<Desk<W>>) -> Result<(), Fault>
where
    <W::Opener as Opener>::Store: Shelf,
{
    let world = &desk.world;
    desk.open_stores()?;
    let mut dumping = Ok(());
    while dumping.is_ok() {
        match (desk.should_dump(), desk.archive()) {
            (false, _) => {}
            (true, None) => {
                let event = Event::error(c"InvalidBlobManifestUrl").unnamed();
                world.report(event.detail(c"Url", &desk.knobs.manifests.location));
            }
            (true, Some(archive)) => {
                let (epoch, seqno) = (desk.epoch.get(), desk.dump_seqno.get());
                let issue = Issue { epoch, seqno };
                let bytes = archive.dump(issue, desk.knobs.system.clone()).await;
                world.gauge(Gauge::ManifestSeqno, seqno);
                desk.count_manifest(bytes);
                world.gauge(Gauge::ManifestDumped, world.now() as i64);
                desk.dump_seqno.set(seqno + 1);
            }
        }
        dumping = world
            .pause(desk.knobs.dump_spacing, Priority::DEFAULT_DELAY)
            .await;
    }
    dumping
}
