use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::{
    database::{Database, Dialect, Transaction, persevere},
    file::restoring::preloading::coalesce_until,
    uid::Uid,
};
use crustacean_blob::{
    inheritance::Stage,
    lineage::{Ancestor, GranuleId},
    purge::{Batch, Excavation, Expired, Intent, Purge, Reach, Removal, Trim},
};
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    version::Version,
};
use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    eventual::Eventual,
    fault::Fault,
    host::Odds,
    priority::Priority,
};
use futures::try_join;

use crate::{
    depot::Store,
    manager::{
        desk::{Desk, Place, SYSTEM_WRITER},
        ledger::{PURGED, PURGES, PURGES_CHANGED, decoded_intent, merge_key, placed, section},
        world::{Counter, Keeping, Work, World},
    },
    migrating::user_keys,
    records::{
        FORCE_PURGED, FileKey, Inheritance, Kind, Lease, MAPPING, SplitKey, decoded_history,
        encoded_owner, history_key,
    },
    regions::assign,
    shelves::{Files, Purging, latest_history, past_files, purging},
};

const HEIR_REST: f64 = 1.0;
const VERIFYING_REST: f64 = 1.0;
const MERGING_REST: f64 = 1.0;
const FEW: Odds = Odds::Chance(0.1);
const UNVERIFIED: Version = Version(-1);
const PLENTY: usize = 10_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Past {
    Disposable,
    Remembered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Heirs {
    None,
    Ready,
    Unready,
}

impl<W: World> Desk<W> {
    async fn examine_heirs(
        &self,
        transaction: &Work<W>,
        remaining: &RefCell<KeyRange>,
        everything: &KeyRange,
    ) -> Result<Heirs, Fault> {
        let fanout = self.knobs.split_fanout;
        let limit = match self.stumbles(15, FEW) {
            true => self.world.between(1..fanout.max(2) as i64) as usize,
            false => fanout,
        };
        let range = remaining.borrow().clone();
        let rows = transaction.scan(&range, limit).await?;
        let limited = rows.clone().complete().is_err();
        let rows = rows.every();
        let mut heirs = match (rows.is_empty() && !limited, range == *everything) {
            (true, true) => Heirs::None,
            _ => Heirs::Ready,
        };
        let mut waiting = rows.iter();
        while let (Heirs::Ready, Some(row)) = (heirs, waiting.next()) {
            let child = SplitKey::decoded(&row.key)?.child;
            heirs = match Inheritance::decoded(&row.value)?.stage {
                Stage::Done | Stage::Unrecognized => Heirs::Ready,
                Stage::Initialized => Heirs::Unready,
                Stage::Assigned => {
                    let files = transaction.scan(&FileKey::all_of(child), 1).await?;
                    match files.every().is_empty() {
                        true => Heirs::Unready,
                        false => Heirs::Ready,
                    }
                }
            };
        }
        match (heirs, limited, rows.last()) {
            (Heirs::Unready, _, _) => {
                transaction.reset()?;
                self.world.pause(HEIR_REST, Priority::DEFAULT_DELAY).await?;
                remaining.replace(everything.clone());
            }
            (Heirs::Ready, true, Some(last)) => {
                remaining.replace(range.since(&successor(&last.key)));
            }
            (Heirs::Ready, _, _) => {
                remaining.replace(everything.since(everything.end()));
            }
            (Heirs::None, _, _) => {}
        }
        Ok(heirs)
    }

    async fn outlive_split(self: Rc<Self>, granule: GranuleId) -> Result<Past, Fault> {
        let transaction = self.world.database().begin(Dialect::Native);
        let everything = SplitKey::all_of(granule);
        let remaining = RefCell::new(everything.clone());
        let mut heirs = Heirs::Ready;
        while heirs != Heirs::None && !remaining.borrow().is_empty() {
            heirs = persevere(&transaction, SYSTEM_WRITER, async |transaction| {
                self.examine_heirs(transaction, &remaining, &everything)
                    .await
            })
            .await?;
        }
        Ok(match heirs {
            Heirs::None => Past::Disposable,
            Heirs::Ready | Heirs::Unready => Past::Remembered,
        })
    }

    async fn outlive_merge(self: Rc<Self>, child: Option<GranuleId>) -> Result<(), Fault> {
        let database = self.world.database();
        database.discard_unbound(Dialect::Native);
        match child {
            None => Ok(()),
            Some(child) => {
                let transaction = database.begin(Dialect::Native);
                let files = FileKey::all_of(child);
                let mut waiting = true;
                while waiting {
                    waiting = persevere(&transaction, SYSTEM_WRITER, async |transaction| {
                        let found = transaction.scan(&files, 1).await?.every();
                        if found.is_empty() {
                            self.world.pause(HEIR_REST, Priority::DEFAULT_DELAY).await?;
                        }
                        Ok(found.is_empty())
                    })
                    .await?;
                }
                Ok(())
            }
        }
    }

    async fn outlive(self: Rc<Self>, removal: &Removal) -> Result<Past, Fault> {
        let split = Eventual::launch(self.clone().outlive_split(removal.granule));
        let merge = Eventual::launch(self.clone().outlive_merge(removal.merged_into));
        let (past, ()) = try_join!(split.into_future(), merge.into_future())?;
        Ok(past)
    }

    fn delete_files<'a>(
        &self,
        place: &Place<W>,
        names: impl Iterator<Item = &'a Bytes>,
    ) -> Result<Vec<Eventual<()>>, Fault> {
        names
            .map(|name| {
                let name = std::str::from_utf8(name)
                    .map_err(|_| Fault::violated("a file name is readable text"))?;
                let store = place.store_of(name)?;
                Ok(Eventual::launch(store.delete(name)?))
            })
            .collect()
    }

    async fn remove(
        self: Rc<Self>,
        removal: Removal,
        purge: Purge,
        parents: Eventual<()>,
    ) -> Result<(), Fault> {
        let database = self.world.database();
        database.discard_unbound(Dialect::Native);
        parents.await?;
        self.world.pause(0.0, Priority::DEFAULT_DELAY).await?;
        let (granule, range) = (removal.granule, &removal.place.range);
        let past = match purge.reach {
            Reach::Everything => Past::Disposable,
            Reach::Expired => self.clone().outlive(&removal).await?,
        };
        let place = self.place_of(range).await?;
        let files = past_files(self.world.clone(), database.clone(), granule).await?;
        let names = files.snapshots.iter().chain(&files.deltas);
        let deletions = self.delete_files(&place, names.map(|file| &file.name))?;
        let count = deletions.len();
        Eventual::<()>::all(deletions).await?;
        self.risk_restart(16).await?;
        let history = history_key(range, removal.place.since);
        let transaction = database.begin(Dialect::Native);
        persevere(&transaction, SYSTEM_WRITER, async |transaction| {
            if past == Past::Disposable {
                transaction.clear(&KeyRange::single(history.clone()))?;
            }
            transaction.clear(&FileKey::all_of(granule))?;
            if purge.reach == Reach::Everything {
                self.check_native_lock(transaction).await?;
                self.destroy_feed(transaction, granule, range).await?;
                transaction.clear(&KeyRange::single(Lease::key(range)))?;
                transaction.clear(&SplitKey::all_of(granule))?;
                transaction.clear(&KeyRange::single(merge_key(granule)))?;
            }
            transaction.commit().await
        })
        .await?;
        self.risk_restart(17).await?;
        self.note_purge(c"GranuleFullPurge", granule, purge, count);
        self.world.count(Counter::FullyPurged, 1);
        self.world.count(Counter::FilesPurged, count as i64);
        Ok(())
    }

    fn note_purge(
        &self,
        kind: &'static std::ffi::CStr,
        granule: GranuleId,
        purge: Purge,
        files: usize,
    ) {
        self.world.report(
            self.alarm(Severity::Debug, kind)
                .detail(c"GranuleID", Uid(granule.0))
                .detail(c"PurgeVersion", purge.until.0)
                .detail(c"FilesPurged", files),
        );
    }

    async fn trim(self: Rc<Self>, trim: Trim, purge: Purge) -> Result<(), Fault> {
        let database = self.world.database();
        database.discard_unbound(Dialect::Native);
        let granule = trim.granule;
        let place = self.place_of(&trim.range).await?;
        let files = past_files(self.world.clone(), database.clone(), granule).await?;
        match expired(&files, purge.until) {
            None => Ok(()),
            Some(expired) => {
                let snapshots = files.snapshots[..expired.snapshots].iter().rev();
                let deltas = files.deltas[..expired.deltas].iter();
                let doomed = || {
                    let snapshots = snapshots.clone().map(|file| (Kind::Snapshot, file));
                    snapshots.chain(deltas.clone().map(|file| (Kind::Delta, file)))
                };
                let names = doomed().map(|(_, file)| &file.name);
                let deletions = self.delete_files(&place, names)?;
                let count = deletions.len();
                Eventual::<()>::all(deletions).await?;
                let keys: Vec<Bytes> = doomed()
                    .map(|(kind, file)| {
                        let version = file.version;
                        FileKey {
                            granule,
                            version,
                            kind,
                        }
                        .encoded()
                    })
                    .collect();
                let transaction = database.begin(Dialect::Native);
                persevere(&transaction, SYSTEM_WRITER, async |transaction| {
                    keys.iter()
                        .try_for_each(|key| transaction.clear(&KeyRange::single(key.clone())))?;
                    transaction.commit().await
                })
                .await?;
                self.note_purge(c"GranulePartialPurge", granule, purge, count);
                self.world.count(Counter::PartiallyPurged, 1);
                self.world.count(Counter::FilesPurged, count as i64);
                Ok(())
            }
        }
    }

    async fn wait_until_blobbed(self: Rc<Self>, range: KeyRange) -> Result<(), Fault> {
        let database = self.world.database();
        database.discard_unbound(Dialect::Native);
        let transaction = database.begin(Dialect::Native);
        let verifying: RefCell<Option<Eventual<Option<Version>>>> = RefCell::default();
        let mut waiting = true;
        while waiting {
            waiting = persevere(&transaction, SYSTEM_WRITER, async |transaction| {
                let verified = Eventual::launch(self.world.verify(&range));
                drop(verifying.replace(Some(verified.clone())));
                let settled = match purging(transaction, &range).await? {
                    Purging::Untouched => {
                        let version = verified.await?;
                        version.is_some_and(|version| version != UNVERIFIED)
                    }
                    Purging::Partial | Purging::Complete => true,
                };
                if !settled {
                    transaction.reset()?;
                    self.world
                        .pause(VERIFYING_REST, Priority::DEFAULT_DELAY)
                        .await?;
                    self.world.report(
                        self.event(c"WaitForcePurgeBlobbifiedBlocking")
                            .repeated(Repetition::OncePerMinute)
                            .detail(c"Range", &range),
                    );
                }
                Ok(!settled)
            })
            .await?;
        }
        Ok(())
    }

    fn purge_event(&self, kind: &'static std::ffi::CStr, intent: &Intent) -> Event {
        self.event(kind)
            .detail(c"Range", &intent.range)
            .detail(c"PurgeVersion", intent.purge.until.0)
            .detail(c"Force", i64::from(intent.purge.reach == Reach::Everything))
    }

    fn blobbed_within(&self, range: &KeyRange) -> Vec<KeyRange> {
        self.ask(|manager| manager.territory.within(range))
    }

    async fn announce_purge(
        self: &Rc<Self>,
        transaction: &Work<W>,
        known: &[KeyRange],
        range: &KeyRange,
    ) -> Result<(), Fault> {
        let waiting = known
            .iter()
            .map(|known| Eventual::launch(self.clone().wait_until_blobbed(known.clone())))
            .collect();
        Eventual::<()>::all(waiting).await?;
        self.tell(|manager| manager.purge(range));
        let prefix = Bytes::from_static(FORCE_PURGED);
        let purged = Bytes::from_static(PURGED);
        persevere(transaction, SYSTEM_WRITER, async |transaction| {
            self.check_native_lock(transaction).await?;
            let last = user_keys();
            coalesce_until(transaction, &prefix, range, last.end(), &purged).await?;
            transaction.commit().await?;
            self.risk_restart(18).await
        })
        .await?;
        transaction.reset()
    }

    async fn wait_for_evaluations(&self, range: &KeyRange) -> Result<(), Fault> {
        let running = self.evaluations(range);
        if !running.is_empty() {
            Eventual::<()>::all(running).await?;
        }
        while self.is_merging(range) {
            self.world
                .pause_about(MERGING_REST, Priority::DEFAULT_DELAY)
                .await?;
        }
        Ok(())
    }

    fn revoke_purged(self: &Rc<Self>, range: &KeyRange) -> Result<BTreeSet<Bytes>, Fault> {
        let mut boundaries = BTreeSet::new();
        for known in self.blobbed_within(range) {
            let inner = [known.begin(), known.end()]
                .into_iter()
                .filter(|key| *key > range.begin() && *key < range.end());
            boundaries.extend(inner.cloned());
            self.revoke(&known, Keeping::Disposed)?;
        }
        Ok(boundaries)
    }

    async fn survey_past(
        &self,
        transaction: &Work<W>,
        intent: &Intent,
        active: Vec<KeyRange>,
    ) -> Result<Excavation, Fault> {
        let mut excavation = Excavation::new(intent.purge);
        let range = &intent.range;
        for granule in active {
            match granule.begin() < range.begin() || granule.end() > range.end() {
                true => self.world.report(
                    self.alarm(Severity::Warning, c"GranulePurgeRangesUnaligned")
                        .detail(c"PurgeRange", range)
                        .detail(c"GranuleRange", &granule),
                ),
                false => {
                    let latest = persevere(transaction, SYSTEM_WRITER, async |transaction| {
                        latest_history(transaction, &granule).await
                    })
                    .await?;
                    if let Some(record) = latest {
                        excavation.begin_at(Ancestor {
                            range: granule,
                            since: record.born.since,
                        });
                    }
                }
            }
        }
        while let Some(wanted) = excavation.wanted().cloned() {
            let key = history_key(&wanted.range, wanted.since);
            let stored = persevere(transaction, SYSTEM_WRITER, async |transaction| {
                transaction.get(&key).await
            })
            .await?;
            let record = stored
                .map(|stored| decoded_history(wanted, &stored))
                .transpose()?;
            excavation.supply(record).map_err(Fault::genuine)?;
        }
        Ok(excavation)
    }

    async fn remove_all(
        self: &Rc<Self>,
        removals: Vec<Removal>,
        purge: Purge,
    ) -> Result<(), Fault> {
        let mut removing: Vec<Eventual<()>> = Vec::with_capacity(removals.len());
        for removal in removals {
            let parents = removal
                .after
                .iter()
                .map(|parent| removing[*parent].clone())
                .collect();
            let parents = Eventual::<()>::all(parents);
            removing.push(Eventual::launch(
                self.clone().remove(removal, purge, parents),
            ));
        }
        if !removing.is_empty() {
            Eventual::<()>::all(removing).await?;
        }
        Ok(())
    }

    async fn vacate(
        &self,
        transaction: &Work<W>,
        range: &KeyRange,
        boundaries: &BTreeSet<Bytes>,
    ) -> Result<(), Fault> {
        transaction.reset()?;
        SYSTEM_WRITER
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        let nobody = encoded_owner(Uid::default());
        persevere(transaction, &[], async |transaction| {
            self.check_native_lock(transaction).await?;
            assign(transaction.clone(), MAPPING, range.clone(), nobody.clone()).await?;
            boundaries
                .iter()
                .try_for_each(|key| transaction.set(&placed(MAPPING, key), &nobody))?;
            transaction.commit().await
        })
        .await
    }

    async fn excavate(
        self: &Rc<Self>,
        transaction: &Work<W>,
        intent: &Intent,
    ) -> Result<(), Fault> {
        let (range, purge) = (&intent.range, intent.purge);
        self.wait_for_evaluations(range).await?;
        let active: Vec<KeyRange> = self.ask(|manager| {
            let owned = manager.owned(range);
            owned.into_iter().map(|tile| tile.range).collect()
        });
        let boundaries = match purge.reach {
            Reach::Everything => self.revoke_purged(range)?,
            Reach::Expired => BTreeSet::new(),
        };
        let excavation = self.survey_past(transaction, intent, active).await?;
        let removals = excavation.removals().map_err(Fault::genuine)?;
        let trims: Vec<Trim> = excavation.trims().cloned().collect();
        self.world.report(
            self.purge_event(c"PurgeGranulesTraversalComplete", intent)
                .detail(c"VisitedCount", excavation.visited())
                .detail(c"DeletingFullyCount", removals.len())
                .detail(c"DeletingPartiallyCount", trims.len()),
        );
        self.remove_all(removals, purge).await?;
        let trimming = trims
            .into_iter()
            .map(|trim| Eventual::launch(self.clone().trim(trim, purge)))
            .collect();
        Eventual::<()>::all(trimming).await?;
        self.risk_restart(19).await?;
        if purge.reach == Reach::Everything {
            self.vacate(transaction, range, &boundaries).await?;
        }
        self.risk_restart(20).await?;
        self.world
            .report(self.purge_event(c"PurgeGranulesComplete", intent));
        self.world.count(Counter::Purges, 1);
        Ok(())
    }

    async fn purge(self: Rc<Self>, intent: Intent) -> Result<(), Fault> {
        let database = self.world.database();
        database.discard_unbound(Dialect::Native);
        self.world
            .report(self.purge_event(c"PurgeGranulesBegin", &intent));
        let transaction = database.begin(Dialect::Native);
        let known = self.blobbed_within(&intent.range);
        if intent.purge.reach == Reach::Everything {
            self.announce_purge(&transaction, &known, &intent.range)
                .await?;
        }
        match known.is_empty() {
            true => {
                self.world
                    .report(self.purge_event(c"PurgeGranulesSkippingUnknownRange", &intent));
                Ok(())
            }
            false => self.excavate(&transaction, &intent).await,
        }
    }

    fn assess_purges(&self, purged: Result<(), Fault>) -> Result<(), Fault> {
        match purged {
            Ok(()) => Ok(()),
            Err(fault) => match fault.code {
                ErrorCode::OPERATION_CANCELLED
                | ErrorCode::HTTP_REQUEST_FAILED
                | ErrorCode::BLOB_MANAGER_REPLACED
                | ErrorCode::PLATFORM_ERROR => Err(fault),
                _ => {
                    let kind = c"BlobManagerUnexpectedErrorPurgeRanges";
                    Err(self.unexpected(self.alarm(Severity::Error, kind), fault))
                }
            },
        }
    }

    async fn carry_out_purges(
        self: &Rc<Self>,
        transaction: &Work<W>,
        purges: &RefCell<Vec<Eventual<()>>>,
    ) -> Result<Option<Bytes>, Fault> {
        drop(purges.take());
        self.check_lock(transaction).await?;
        let limit = match self.stumbles(21, Odds::Usual) {
            true => 1,
            false => PLENTY,
        };
        let rows = transaction.scan(&section(PURGES), limit).await?.every();
        match rows.is_empty() {
            true => {
                let changed = Eventual::launch(transaction.watch(PURGES_CHANGED));
                transaction.commit().await?;
                changed.await?;
                transaction.reset()?;
                Ok(None)
            }
            false => {
                let intents = rows
                    .iter()
                    .map(|row| decoded_intent(&row.value))
                    .collect::<Result<Vec<_>, _>>()?;
                let batch = Batch::gather(&intents);
                let last = rows[batch.taken - 1].key.clone();
                let started = batch
                    .purges
                    .into_iter()
                    .map(|intent| Eventual::launch(self.clone().purge(intent)))
                    .collect::<Vec<_>>();
                purges.replace(started.clone());
                self.assess_purges(Eventual::<()>::all(started).await)?;
                Ok(Some(last))
            }
        }
    }
}

fn expired(files: &Files, until: Version) -> Option<Expired> {
    let [snapshots, deltas] = [&files.snapshots, &files.deltas]
        .map(|files| files.iter().map(|file| file.version).collect::<Vec<_>>());
    Expired::among(&snapshots, &deltas, until)
}

pub async fn watch_purges<W: World>(desk: Rc<Desk<W>>) -> Result<(), Fault> {
    desk.open_stores()?;
    desk.recovered.promised().await?;
    desk.ranges_loaded.promised().await?;
    let purging = Cell::new(Ok(()));
    while purging.get().is_ok() {
        let transaction = desk.world.database().begin(Dialect::ReadsItsWrites);
        let purges = RefCell::default();
        let mut last = None;
        while last.is_none() {
            last = persevere(&transaction, SYSTEM_WRITER, async |transaction| {
                desk.carry_out_purges(transaction, &purges).await
            })
            .await?;
        }
        desk.risk_restart(22).await?;
        transaction.reset()?;
        let done = last.unwrap_or_else(|| Bytes::from_static(PURGES));
        let done =
            KeyRange::new(Bytes::from_static(PURGES), successor(&done)).map_err(Fault::genuine)?;
        let cleaned = persevere(&transaction, SYSTEM_WRITER, async |transaction| {
            transaction.clear(&done)?;
            desk.check_lock(transaction).await?;
            transaction.commit().await
        });
        purging.set(cleaned.await);
    }
    purging.get()
}
