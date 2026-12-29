use std::rc::Rc;

use crustacean_backup::{
    database::{Database, Dialect, Transaction, persevere},
    uid::Uid,
};
use crustacean_blob::{
    evaluation::Stamp,
    lineage::{Ancestor, GranuleId},
    merging::{Candidate, Weight, Window},
    workforce::WorkerId,
};
use crustacean_core::{
    key::{KeyRange, successor},
    version::Version,
};
use crustacean_management::{feed, office::Office};
use crustacean_runtime::{
    event::Event, eventual::Eventual, fault::Fault, host::Setting, priority::Priority,
};
use futures::{
    future::{Either, select},
    try_join,
};

use crate::{
    manager::{
        desk::{Desk, REPLACED, SYSTEM_WRITER},
        flushing::Flush,
        halting::{Halted, unless_moot},
        ledger::{MERGE_BOUNDARIES, Merge, merge_key, placed},
        world::{Counter, Keeping, Work, World},
    },
    records::{Lease, MAPPING, encoded_history, encoded_owner, feed_key, history_key},
    regions::assign,
    shelves::Purging,
};

const RETIRED: i64 = i64::MAX;
const HURRIED_REST: f64 = 5.0;
const LEAST_REST: f64 = 5.0;
const CROWD: usize = 10;

impl<W: World> Desk<W> {
    async fn stop_if_purged(
        &self,
        transaction: &Work<W>,
        granule: GranuleId,
        range: &KeyRange,
        event: Event,
    ) -> Result<(), Halted> {
        match self.purging(transaction, range).await? {
            Purging::Untouched => Ok(()),
            Purging::Partial | Purging::Complete => {
                self.world.report(event.detail(c"GranuleRange", range));
                let native = self.world.beneath(transaction);
                self.destroy_feed(&native, granule, range).await?;
                transaction.commit().await?;
                self.tell(|manager| manager.mergers.forget(range));
                Err(Halted::Moot)
            }
        }
    }

    async fn record_start(
        &self,
        transaction: &Work<W>,
        granule: GranuleId,
        range: &KeyRange,
        parents: &[Candidate],
    ) -> Result<Version, Halted> {
        self.check_lock(transaction).await?;
        let cancelled = self.event(c"GranuleMergeStartCancelledForcePurge");
        self.stop_if_purged(transaction, granule, range, cancelled)
            .await?;
        transaction.stamp(&merge_key(granule), &Merge::encoded(range, parents))?;
        let (office, key) = (self.world.office(), feed_key(granule));
        feed::update(office, transaction, &key, feed::Change::Create, range).await?;
        transaction.commit().await?;
        self.risk_restart(7).await?;
        let version = transaction.committed_version();
        self.tell(|manager| manager.mergers.persist(range, version));
        Ok(version)
    }

    async fn caretaker_of(&self, range: &KeyRange) -> Result<Uid, Fault> {
        let owner = self.ask(|manager| {
            manager
                .owned(range)
                .iter()
                .map(|tile| *tile.value)
                .find(|owner| *owner != WorkerId::NOBODY)
        });
        match owner {
            Some(owner) => Ok(Uid(owner.0)),
            None => {
                while self.peers.borrow().is_empty() {
                    let recruited = self.recruits.next_change();
                    match select(recruited, self.found_peers().promised()).await {
                        Either::Left((changed, _)) | Either::Right((changed, _)) => changed?,
                    }
                }
                let first = self.peers.borrow().keys().next().copied();
                first.ok_or_else(|| Fault::violated("a blob worker was found"))
            }
        }
    }

    async fn record_finish(
        &self,
        transaction: &Work<W>,
        merge: &Merge,
        caretaker: Uid,
    ) -> Result<(), Halted> {
        let Merge {
            granule,
            range,
            since,
            parents,
        } = merge;
        self.check_lock(transaction).await?;
        let cancelled = self.event(c"GranuleMergeCancelledForcePurge");
        self.stop_if_purged(transaction, *granule, range, cancelled)
            .await?;
        transaction.clear(&KeyRange::single(merge_key(*granule)))?;
        let native = self.world.beneath(transaction);
        let epoch = self.epoch.get();
        for parent in parents {
            let key = Lease::key(&parent.range);
            let stored = transaction.get(&key);
            let boundary = placed(MERGE_BOUNDARIES, parent.range.begin());
            transaction.clear(&KeyRange::single(boundary))?;
            self.destroy_feed(&native, parent.granule.id, &parent.range)
                .await?;
            let stored = stored.await?;
            let stored = stored.ok_or_else(|| Fault::violated("a granule has a lease"))?;
            let retired = Lease {
                stamp: Stamp {
                    epoch,
                    seqno: RETIRED,
                },
                ..Lease::decoded(&stored)?
            };
            transaction.set(&key, &retired.encoded())?;
        }
        let inner = KeyRange::new(
            successor(&placed(MERGE_BOUNDARIES, range.begin())),
            placed(MERGE_BOUNDARIES, range.end()),
        )
        .map_err(Fault::genuine)?;
        transaction.clear(&inner)?;
        let lease = Lease {
            stamp: Stamp {
                epoch,
                seqno: self.tell(|manager| manager.take_seqno()),
            },
            granule: *granule,
        };
        transaction.set(&Lease::key(range), &lease.encoded())?;
        let ancestors: Vec<Ancestor> = parents
            .iter()
            .map(|parent| Ancestor {
                range: parent.range.clone(),
                since: parent.granule.since,
            })
            .collect();
        let history = encoded_history(*granule, &ancestors);
        transaction.set(&history_key(range, *since), &history)?;
        let owner = encoded_owner(caretaker);
        assign(transaction.clone(), MAPPING, range.clone(), owner).await?;
        transaction.commit().await?;
        parents
            .iter()
            .skip(1)
            .for_each(|parent| self.tell(|manager| manager.mergers.dissolve(parent.range.begin())));
        self.risk_restart(8).await?;
        Ok(())
    }

    async fn persist_finish(&self, merge: &Merge) -> Result<Option<()>, Fault> {
        let transaction = self.world.database().begin(Dialect::ReadsItsWrites);
        let caretaker = self.caretaker_of(&merge.range).await?;
        persevere(&transaction, SYSTEM_WRITER, async |transaction| {
            unless_moot(self.record_finish(transaction, merge, caretaker).await)
        })
        .await
    }

    fn check_boundaries(&self, merge: &Merge) -> Result<(), Fault> {
        let simulated = self.world.setting() == Setting::Simulated;
        let crossed = self.ask(|manager| {
            let inner = &mut merge.parents.iter().skip(1);
            inner.any(|parent| manager.mergers.is_hard(parent.range.begin()))
        });
        match simulated && crossed {
            true => Err(Fault::violated("no merge crosses a hard boundary")),
            false => Ok(()),
        }
    }

    pub async fn finish_merge(self: Rc<Self>, merge: Merge) -> Result<(), Fault> {
        let range = &merge.range;
        self.shift_merges(1);
        self.recovered.promised().await?;
        self.ranges_loaded.promised().await?;
        self.world.pause(0.0, Priority::DEFAULT_DELAY).await?;
        self.check_boundaries(&merge)?;
        let flush = self
            .flush_for_merge(merge.granule, range, merge.since)
            .await?;
        let finished = match flush {
            Flush::Finished => self.persist_finish(&merge).await?,
            Flush::Purged => None,
        };
        match finished {
            None => self.tell(|manager| manager.mergers.forget(range)),
            Some(()) => {
                let stamp = Stamp {
                    epoch: self.epoch.get(),
                    seqno: self.ask(|manager| manager.next_seqno()),
                };
                self.revoke(range, Keeping::Kept)?;
                self.assign(range, None)?;
                self.tell(|manager| manager.finish_merge(range, stamp));
                self.supersede_evaluation(range, None);
            }
        }
        self.shift_merges(-1);
        Ok(())
    }

    async fn merge(self: Rc<Self>, range: KeyRange, parents: Vec<Candidate>) -> Result<(), Fault> {
        self.world.count(Counter::Merges, 1);
        let granule = GranuleId(self.world.office().unique_id().0);
        let transaction = self.world.database().begin(Dialect::ReadsItsWrites);
        let started = persevere(&transaction, SYSTEM_WRITER, async |transaction| {
            unless_moot(
                self.record_start(transaction, granule, &range, &parents)
                    .await,
            )
        })
        .await?;
        drop(transaction);
        match started {
            None => Ok(()),
            Some(since) => {
                let merge = Merge {
                    granule,
                    range,
                    since,
                    parents,
                };
                self.finish_merge(merge).await
            }
        }
    }

    fn try_merging(self: &Rc<Self>, run: Vec<Candidate>) -> Result<(), Fault> {
        let range = self
            .tell(|manager| manager.start_merge(&run))
            .map_err(Fault::genuine)?;
        if let Some(range) = range {
            let merging = self.clone().merge(range.clone(), run);
            let kind = c"UnexpectedErrorGranuleMerge";
            self.crew
                .rely_on(self.clone().observe_merge(range, kind, merging));
        }
        Ok(())
    }

    pub async fn observe_merge(
        self: Rc<Self>,
        range: KeyRange,
        kind: &'static std::ffi::CStr,
        merging: impl Future<Output = Result<(), Fault>>,
    ) -> Result<(), Fault> {
        merging.await.inspect_err(|fault| {
            if ![Fault::CANCELLED.code, REPLACED.code].contains(&fault.code) {
                self.world.report(
                    Event::error(kind)
                        .unnamed()
                        .because(*fault)
                        .detail(c"Range", &range),
                );
            }
        })
    }

    async fn weigh(self: Rc<Self>, candidates: Vec<Candidate>) -> Result<(), Fault> {
        let adjoining = candidates
            .windows(2)
            .all(|pair| pair[0].range.end() == pair[1].range.begin());
        match adjoining && candidates.len() >= 2 {
            true => Ok(()),
            false => Err(Fault::violated("merge candidates adjoin")),
        }?;
        let checks = self.merge_checks.clone();
        let _permit = checks.take(1, Priority::DEFAULT_YIELD).await?;
        let mut window = Window::new(self.knobs.merge_limits);
        for candidate in candidates {
            let load = self.world.load(&candidate.range).await?;
            let weight = Weight {
                bytes: load.bytes,
                written_per_ksec: load.written_per_ksec,
            };
            self.try_merging(window.offer(candidate, weight))?;
        }
        self.try_merging(window.finish())
    }
}

pub async fn seek_merges<W: World>(desk: Rc<Desk<W>>) -> Result<(), Fault> {
    desk.ranges_loaded.promised().await?;
    let world = &desk.world;
    let usual = desk.knobs.merge_delay;
    world.pause_about(usual, Priority::DEFAULT_DELAY).await?;
    let most = desk.knobs.merge_limits.granules * CROWD;
    let mut seeking = Ok(());
    while seeking.is_ok() {
        let hurried = world.setting() == Setting::Simulated && world.is_hurried();
        let seconds = match hurried {
            true => usual.min(HURRIED_REST),
            false => usual,
        };
        let interval = Eventual::launch(world.pause_about(seconds, Priority::DEFAULT_DELAY));
        let groups = desk.tell(|manager| manager.mergers.survey(most));
        let checks = groups
            .into_iter()
            .map(|group| Eventual::launch(desk.clone().weigh(group)))
            .collect();
        Eventual::<()>::all(checks).await?;
        let least = world.pause(LEAST_REST, Priority::DEFAULT_DELAY);
        seeking = try_join!(interval.into_future(), least).map(|_| ());
    }
    seeking
}
