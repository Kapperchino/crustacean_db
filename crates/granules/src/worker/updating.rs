use std::{collections::VecDeque, rc::Rc};

use crustacean_backup::{
    database::{Database, Dialect, Privilege, persevere},
    uid::Uid,
};
use crustacean_blob::{
    lineage::GranuleId,
    opening::Mode,
    updater::{
        Ancestry, Arrival, Cargo, Compaction, Feed as Source, Finished, FirstSnapshot, Flush,
        Handoff, Kind, Origin, Permission, Rewind, SnapshotFate, Tenure, Updater,
    },
};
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
    future::{Either, pending, select},
};

use crate::{
    records::StoredFile,
    shelves::{Purging, purging},
    worker::{
        compaction::{
            Recompaction, compact, compact_on_parent_feed, compact_with_permission, first_snapshot,
            nominate_for_merge,
        },
        desk::{Desk, Place, give_way, may_reopen},
        granule::{Granule, Opened, Snapshotting},
        world::{
            Assigning, Assignment, Batch, Budget, Buffered, Counter, Course, Feed, Gauge,
            Parentage, World,
        },
        writing::{DeltaDraft, ExtensionDraft, extend_deltas, write_deltas},
    },
};

const LAST_VERSION: Version = Version(i64::MAX);
const READER: &[Privilege] = &[Privilege::FirstInLine, Privilege::LockAware];

struct Flight {
    file: Eventual<StoredFile>,
    kind: Kind,
}

enum Occurrence<B> {
    Arrived(B),
    Landed,
    Demanded,
    Hastened,
}

enum Standing {
    Open,
    Closed,
}

struct Updating<W: World> {
    standing: Standing,
    room: Eventual<()>,
    next_demand: Promised<()>,
    cleanup: Option<Eventual<()>>,
    nomination: Option<Eventual<()>>,
    own_feed: Option<Operation<()>>,
    parent_feed: Option<Operation<()>>,
    pops: VecDeque<Eventual<()>>,
    flights: VecDeque<Flight>,
    granule: Rc<Granule<W>>,
    desk: Rc<Desk<W>>,
}

impl<W: World> Updating<W> {
    fn new(desk: Rc<Desk<W>>, granule: Rc<Granule<W>>) -> Self {
        Self {
            standing: Standing::Open,
            room: Eventual::ready(()),
            next_demand: granule.flush_demand().at_least(Version(1)),
            cleanup: None,
            nomination: None,
            own_feed: None,
            parent_feed: None,
            pops: VecDeque::new(),
            flights: VecDeque::new(),
            granule,
            desk,
        }
    }

    fn close(&mut self) {
        match std::mem::replace(&mut self.standing, Standing::Closed) {
            Standing::Closed => {}
            Standing::Open => {
                self.granule.feed.set(None);
                let buffered = self.granule.progress.get().buffered_bytes;
                self.desk
                    .world
                    .shift(Gauge::BufferedBytes, -(buffered as i64));
            }
        }
    }

    fn follow(
        &self,
        opened: &Opened,
        feed: &W::Feed,
        source: Source,
        since: Version,
    ) -> Operation<()> {
        let range = self.granule.range.clone();
        let course = match (source, &opened.parent) {
            (Source::Parent, Some(split)) => Course {
                granule: split.parent,
                since,
                until: opened.feed_since,
                range: range.clone(),
                parentage: Parentage::Parent,
            },
            _ => Course {
                granule: opened.granule,
                since,
                until: LAST_VERSION,
                range: range.clone(),
                parentage: Parentage::Own,
            },
        };
        let prefix = self.desk.clone().prefix_of(range).boxed_local();
        feed.follow(&course, prefix)
    }

    fn follow_source(&mut self, opened: &Opened, source: Source, since: Version) {
        let feed = self.desk.world.new_feed();
        let followed = Some(self.follow(opened, &feed, source, since));
        match source {
            Source::Parent => self.parent_feed = followed,
            Source::Own => self.own_feed = followed,
        }
        self.granule.feed.set(Some(feed));
    }

    fn pop(&mut self, granule: GranuleId, version: Version) {
        let popped = self.desk.world.pop_feed(granule, version);
        self.pops.push_back(Eventual::launch(popped));
    }

    fn settled(&self) -> Eventual<()> {
        self.flights.back().map_or_else(
            || Eventual::ready(()),
            |last| {
                let last = last.file.clone();
                Eventual::launch(async move { last.await.map(drop) })
            },
        )
    }

    fn nominate(&mut self, id: GranuleId) {
        self.nomination = Some(Eventual::launch(nominate_for_merge(
            self.desk.clone(),
            self.granule.clone(),
            id,
            self.settled(),
        )));
    }

    async fn give_way(&self) -> Result<(), Fault> {
        give_way(&self.desk.world, Priority::BLOB_WORKER_UPDATE_STORAGE).await
    }

    async fn run(
        &mut self,
        opened: Eventual<Rc<Opened>>,
        place: Eventual<Place<W>>,
    ) -> Result<(), Fault> {
        self.granule.resume();
        let opened = opened.clone().await?;
        let place = place.clone().await?;
        self.desk
            .world
            .pause(0.0, Priority::BLOB_WORKER_UPDATE_STORAGE)
            .await?;
        let reached = self.open(&opened, &place).await?;
        match self.desk.mode.get() {
            Mode::Restoring => self.land_every_snapshot().await,
            Mode::Serving => {
                let updater = self.start(&opened, reached)?;
                self.serve(&opened, &place, updater).await
            }
        }
    }

    async fn open(&mut self, opened: &Opened, place: &Place<W>) -> Result<Version, Fault> {
        let granule = self.granule.clone();
        if let Some(existing) = &opened.existing {
            granule.files.replace(existing.clone());
            if let Some(snapshot) = existing.snapshots.last() {
                let deltas: Vec<_> = existing
                    .deltas
                    .iter()
                    .map(StoredFile::placed_logically)
                    .collect();
                granule.revise(|progress| progress.inherit(snapshot.version, &deltas));
            }
        }
        let history = opened.history.as_ref().map(|record| record.born.since);
        match (opened.snapshotting, &opened.sources[..]) {
            (Snapshotting::Unneeded, _) => {
                let (first, last) = {
                    let files = granule.files.borrow();
                    let last = files.latest_snapshot()?.version;
                    (files.first_snapshot()?.version, last)
                };
                granule.revise(|progress| progress.pending_snapshot = last);
                granule.durable_snapshot.set(last);
                granule.first_snapshot.set(first);
                granule
                    .history_since
                    .set(history.ok_or_else(|| Fault::violated("a known granule has a history"))?);
                opened
                    .durable
                    .ok_or_else(|| Fault::violated("a known granule has durable files"))
            }
            (Snapshotting::Needed, []) => {
                match opened.durable {
                    None => Ok(()),
                    Some(_) => Err(Fault::violated("a new granule has no durable files")),
                }?;
                let first = first_snapshot(
                    self.desk.clone(),
                    place.clone(),
                    granule.clone(),
                    opened.granule,
                )
                .await?;
                self.pops.push_back(Eventual::launch(first.pop));
                let version = first.file.version;
                match opened.feed_since <= version {
                    true => Ok(()),
                    false => Err(Fault::violated("the feed starts before the snapshot")),
                }?;
                granule.files.borrow_mut().snapshots.push(first.file);
                granule.durable_snapshot.set(version);
                self.give_way().await?;
                self.begin_at(version, history);
                Ok(version)
            }
            (Snapshotting::Needed, sources) => {
                let oldest = sources.iter().try_fold(LAST_VERSION, |oldest, files| {
                    files
                        .latest_snapshot()
                        .map(|snapshot| oldest.min(snapshot.version))
                })?;
                let version = opened
                    .durable
                    .ok_or_else(|| Fault::violated("inherited files are durable"))?;
                let compacting = Eventual::launch(compact(
                    self.desk.clone(),
                    place.clone(),
                    granule.clone(),
                    opened.granule,
                    sources.to_vec(),
                    version,
                ));
                self.flights.push_back(Flight {
                    file: compacting,
                    kind: Kind::Snapshot,
                });
                granule.durable_snapshot.set(oldest);
                self.begin_at(version, history);
                Ok(version)
            }
        }
    }

    fn begin_at(&self, version: Version, history: Option<Version>) {
        let granule = &self.granule;
        granule.first_snapshot.set(version);
        granule.revise(|progress| progress.pending_snapshot = version);
        granule.history_since.set(history.unwrap_or(version));
    }

    async fn land_every_snapshot(&mut self) -> Result<(), Fault> {
        while let Some(first) = self.flights.front() {
            if first.file.is_settled() {
                let snapshot = first.file.clone().await?;
                let version = snapshot.version;
                self.granule.files.borrow_mut().snapshots.push(snapshot);
                self.granule.durable_snapshot.set(version);
                self.flights.pop_front();
            }
            self.give_way().await?;
        }
        self.granule.readable.settle(Ok(()));
        Ok(())
    }

    fn start(&mut self, opened: &Opened, reached: Version) -> Result<Updater, Fault> {
        self.nominate(opened.granule);
        let granule = self.granule.clone();
        granule.durable_delta.set(reached);
        let updater = {
            let files = granule.files.borrow();
            let pending_snapshot = granule.progress.get().pending_snapshot;
            let origin = Origin {
                first_snapshot: match self.flights.is_empty() {
                    true => FirstSnapshot::Durable,
                    false => FirstSnapshot::InFlight,
                },
                reached,
                durable_snapshot: granule.durable_snapshot.get(),
                pending_snapshot,
                own_feed_since: opened.feed_since,
                ancestry: match &opened.parent {
                    Some(_) => Ancestry::Split,
                    None => Ancestry::Fresh,
                },
                tenure: match &opened.existing {
                    Some(_) => Tenure::Inherited,
                    None => Tenure::New,
                },
                landed: files
                    .deltas_after(pending_snapshot)
                    .iter()
                    .map(StoredFile::placed_logically)
                    .collect(),
                snapshot_bytes: match opened.snapshotting {
                    Snapshotting::Needed => None,
                    Snapshotting::Unneeded => Some(files.latest_snapshot()?.length as i32),
                },
            };
            granule.revise(|progress| Updater::new(origin, self.desk.knobs.tuning, progress))
        };
        granule.reset_reads();
        let next = Version(reached.0 + 1);
        let source = updater.feed();
        let feed = self.desk.world.new_feed();
        let followed = Some(self.follow(opened, &feed, source, next));
        match (source, opened.durable) {
            (Source::Parent, _) => self.parent_feed = followed,
            (Source::Own, None) => self.own_feed = followed,
            (Source::Own, Some(durable)) => {
                self.own_feed = followed;
                match durable.0 + 1 >= opened.feed_since.0 {
                    true => self.pop(opened.granule, Version(durable.0 + 1)),
                    false => Err(Fault::violated("durable files reach the own feed"))?,
                }
            }
        }
        granule.feed.set(Some(feed));
        match granule.readable.is_settled() {
            true => Err(Fault::violated("a granule becomes readable once")),
            false => {
                granule.readable.settle(Ok(()));
                Ok(updater)
            }
        }
    }

    fn land(
        &mut self,
        updater: &mut Updater,
        id: GranuleId,
        file: StoredFile,
    ) -> Result<(), Fault> {
        let finished = updater
            .finish(file.placed_logically(), file.length as i32)
            .map_err(Fault::genuine)?;
        let granule = self.granule.clone();
        let version = file.version;
        let extends = self
            .flights
            .front()
            .is_some_and(|flight| flight.kind == Kind::Extension);
        match (finished, extends) {
            (Finished::Snapshot, _) => {
                granule.files.borrow_mut().snapshots.push(file);
                granule.durable_snapshot.set(version);
            }
            (Finished::ParentDelta | Finished::OwnDelta, true) => {
                if let Some(last) = granule.files.borrow_mut().deltas.last_mut() {
                    last.version = version;
                }
                granule.durable_delta.set(version);
            }
            (Finished::ParentDelta | Finished::OwnDelta, false) => {
                granule.files.borrow_mut().deltas.push(file);
                granule.durable_delta.set(version);
            }
        }
        if finished == Finished::OwnDelta {
            self.pop(id, Version(version.0 + 1));
        }
        self.flights.pop_front();
        Ok(())
    }

    async fn land_first(&mut self, updater: &mut Updater, id: GranuleId) -> Result<(), Fault> {
        let first = self.flights.front().map(|flight| flight.file.clone());
        let file = first
            .ok_or_else(|| Fault::violated("a file is in flight"))?
            .await?;
        self.land(updater, id, file)?;
        self.give_way().await
    }

    async fn land_settled(&mut self, updater: &mut Updater, id: GranuleId) -> Result<(), Fault> {
        while self
            .flights
            .front()
            .is_some_and(|first| first.file.is_settled())
        {
            self.land_first(updater, id).await?;
        }
        while let Some(first) = self.pops.front().filter(|first| first.is_settled()) {
            first.clone().await?;
            self.pops.pop_front();
        }
        Ok(())
    }

    async fn serve(
        &mut self,
        opened: &Opened,
        place: &Place<W>,
        mut updater: Updater,
    ) -> Result<(), Fault> {
        let mut serving = Ok(());
        while serving.is_ok() {
            serving = self.turn(opened, place, &mut updater).await;
        }
        serving
    }

    async fn turn(
        &mut self,
        opened: &Opened,
        place: &Place<W>,
        updater: &mut Updater,
    ) -> Result<(), Fault> {
        self.land_settled(updater, opened.granule).await?;
        let world = self.desk.world.clone();
        match self.desk.mishap(11, 0.001) {
            true => {
                let seconds = world.uniform();
                world
                    .pause(seconds, Priority::BLOB_WORKER_READ_CHANGE_FEED)
                    .await
            }
            false => {
                world
                    .pause(0.0, Priority::BLOB_WORKER_READ_CHANGE_FEED)
                    .await
            }
        }?;
        let arrived = match self.wait_for_news(opened, updater).await {
            Ok(arrived) => arrived,
            Err(fault) if fault.code == ErrorCode::END_OF_STREAM => {
                self.leave_parent(opened, updater)?;
                None
            }
            Err(fault) => Err(fault)?,
        };
        if let Some(batch) = arrived {
            self.accept(opened, updater, batch)?;
        }
        self.flush(opened, place, updater).await?;
        self.compact(opened, place, updater).await
    }

    async fn next_occurrence(&mut self) -> Result<Occurrence<<W::Feed as Feed>::Batch>, Fault> {
        let feed = self
            .granule
            .feed
            .get()
            .ok_or_else(|| Fault::violated("an open granule follows a feed"))?;
        let landed = match self.flights.front() {
            Some(first) => first
                .file
                .clone()
                .into_future()
                .map(|file| file.map(drop))
                .boxed_local(),
            None => pending().boxed_local(),
        };
        let hastened = self.granule.haste().promised();
        let news = select(feed.next(), landed);
        let wishes = select(&mut self.next_demand, hastened);
        match select(news, wishes).await {
            Either::Left((Either::Left((arrived, _)), _)) => arrived.map(Occurrence::Arrived),
            Either::Left((Either::Right((landed, _)), _)) => landed.map(|()| Occurrence::Landed),
            Either::Right((Either::Left((demanded, _)), _)) => {
                demanded.map(|()| Occurrence::Demanded)
            }
            Either::Right((Either::Right((hastened, _)), _)) => {
                hastened.map(|()| Occurrence::Hastened)
            }
        }
    }

    async fn wait_for_news(
        &mut self,
        opened: &Opened,
        updater: &mut Updater,
    ) -> Result<Option<<W::Feed as Feed>::Batch>, Fault> {
        match self.next_occurrence().await? {
            Occurrence::Arrived(batch) => {
                self.confirm_unpopped(opened, &batch)?;
                Ok(Some(batch))
            }
            Occurrence::Landed => Ok(None),
            Occurrence::Demanded => {
                let demands = self.granule.flush_demand();
                self.next_demand = demands.at_least(updater.demand(demands.get()));
                Ok(None)
            }
            Occurrence::Hastened => {
                self.desk.world.pause(0.0, Priority::DEFAULT_DELAY).await?;
                Ok(None)
            }
        }
    }

    fn confirm_unpopped(
        &self,
        opened: &Opened,
        batch: &<W::Feed as Feed>::Batch,
    ) -> Result<(), Fault> {
        let buffered = self.granule.progress.get().buffered;
        let popped = self
            .granule
            .feed
            .get()
            .map_or(Version(-1), |feed| feed.popped());
        match buffered.0 < popped.0 - 1 {
            false => Ok(()),
            true => {
                let first = batch
                    .summaries()
                    .first()
                    .map_or(-1, |first| first.version.0);
                self.desk.world.report(
                    Event::info(c"BlobWorkerChangeFeedPopped")
                        .detail(c"Granule", &self.granule.range)
                        .detail(c"GranuleID", Uid(opened.granule.0))
                        .detail(c"BufferedDeltaVersion", buffered.0)
                        .detail(c"MutationVersion", first)
                        .detail(c"PopVersion", popped.0),
                );
                Err(Fault::genuine(ErrorCode::CHANGE_FEED_POPPED))
            }
        }
    }

    fn leave_parent(&mut self, opened: &Opened, updater: &mut Updater) -> Result<(), Fault> {
        let granule = self.granule.clone();
        let reached = granule
            .feed
            .get()
            .map_or(Version(-1), |feed| feed.version());
        granule
            .revise(|progress| updater.leave_parent(progress, reached))
            .map_err(Fault::genuine)?;
        self.cleanup = Some(Eventual::launch(clean_up(
            self.desk.clone(),
            granule.clone(),
            granule.progress.get().buffered,
        )));
        self.follow_source(opened, Source::Own, opened.feed_since);
        Ok(())
    }

    fn accept(
        &mut self,
        opened: &Opened,
        updater: &mut Updater,
        batch: <W::Feed as Feed>::Batch,
    ) -> Result<(), Fault> {
        let granule = self.granule.clone();
        let summaries = batch.summaries();
        let arrivals: Vec<Arrival> = summaries
            .iter()
            .map(|summary| Arrival {
                version: summary.version,
                cargo: summary.cargo,
            })
            .collect();
        let receipt = granule
            .revise(|progress| updater.receive(progress, &arrivals))
            .map_err(Fault::genuine)?;
        for place in receipt.accepted {
            let summary = &summaries[place];
            if let Cargo::Changes(bytes) = summary.cargo {
                self.desk.world.count(Counter::FeedBytes, bytes as i64);
                self.desk.world.shift(Gauge::BufferedBytes, bytes as i64);
            }
            granule.recent.borrow_mut().push(Buffered {
                batch: batch.clone(),
                place,
                version: summary.version,
                logical_bytes: summary.logical_bytes,
            });
        }
        if let Some(rewind) = receipt.rewind {
            self.rewind(opened, rewind);
        }
        Ok(())
    }

    fn rewind(&mut self, opened: &Opened, rewind: Rewind) {
        let kept = self.flights.len() - rewind.cancelled;
        self.flights
            .iter()
            .skip(kept)
            .for_each(|flight| flight.file.cancel());
        (0..rewind.cancelled).for_each(|_| {
            self.flights.pop_back();
        });
        let granule = self.granule.clone();
        granule.recent.borrow_mut().truncate(rewind.buffered);
        if rewind.snapshot == SnapshotFate::Cancelled {
            self.nominate(opened.granule);
            granule.reset_reads();
        }
        granule.forget_flush_demands();
        self.next_demand = granule.flush_demand().at_least(Version(1));
        if rewind.feed == Source::Parent {
            self.cleanup = None;
        }
        self.follow_source(opened, rewind.feed, Version(rewind.reread_after.0 + 1));
    }

    async fn flush(
        &mut self,
        opened: &Opened,
        place: &Place<W>,
        updater: &mut Updater,
    ) -> Result<(), Fault> {
        let trigger = self.granule.trigger();
        let flush = self
            .granule
            .revise(|progress| updater.flush(progress, trigger))
            .map_err(Fault::genuine)?;
        match flush {
            None => Ok(()),
            Some(flush) => {
                self.launch_flush(opened, place, &flush);
                match self.room.is_settled() {
                    true => Ok(()),
                    false => {
                        self.room.clone().await?;
                        self.desk.world.pause(0.0, Priority::DEFAULT_DELAY).await
                    }
                }
            }
        }
    }

    fn launch_flush(&mut self, opened: &Opened, place: &Place<W>, flush: &Flush) {
        let (desk, granule) = (self.desk.clone(), self.granule.clone());
        desk.world.report(
            Event::new(Severity::Debug, c"BlobGranuleDeltaFile")
                .detail(c"Granule", &granule.range)
                .detail(c"Version", flush.gathered.map_or(-1, |version| version.0)),
        );
        let leaves = match (flush.handoff, &opened.parent) {
            (Handoff::Completed, Some(split)) => Some(split.parent),
            _ => None,
        };
        let title = granule.title(opened.granule);
        let previous = self.flights.back().map_or_else(
            || Eventual::ready(StoredFile::extension(Version(-1))),
            |last| last.file.clone(),
        );
        let recent = granule.recent.take();
        let file = match flush.kind {
            Kind::Extension => {
                let committed = Eventual::launch(wait_until_committed(
                    desk.clone(),
                    granule.clone(),
                    flush.until,
                ));
                Eventual::launch(extend_deltas(
                    desk.clone(),
                    ExtensionDraft {
                        title,
                        since: flush.since,
                        until: flush.until,
                        previous,
                        committed,
                        leaves,
                    },
                ))
            }
            Kind::Delta | Kind::Snapshot => {
                let budget = (flush.bytes as i64).min(desk.knobs.delta_budget);
                self.room = Eventual::launch(desk.world.take(Budget::DeltaWrites, budget));
                let committed = Eventual::launch(wait_until_committed(
                    desk.clone(),
                    granule.clone(),
                    flush.until,
                ));
                Eventual::launch(write_deltas(
                    desk.clone(),
                    place.clone(),
                    DeltaDraft {
                        title,
                        deltas: recent,
                        until: flush.until,
                        previous,
                        committed,
                        leaves,
                        room: self.room.clone(),
                        budget,
                    },
                ))
            }
        };
        self.flights.push_back(Flight {
            file,
            kind: flush.kind,
        });
        desk.world
            .shift(Gauge::BufferedBytes, -(flush.bytes as i64));
    }

    async fn compact(
        &mut self,
        opened: &Opened,
        place: &Place<W>,
        updater: &mut Updater,
    ) -> Result<(), Fault> {
        let trigger = self.granule.trigger();
        let horizon = self.desk.knobs.life_versions;
        let compaction = self
            .granule
            .revise(|progress| updater.compact(progress, trigger, horizon))
            .map_err(Fault::genuine)?;
        match compaction {
            None => Ok(()),
            Some(compaction) => {
                self.launch_compaction(opened, place, &compaction)?;
                if compaction.blocking > 0 {
                    self.desk.world.count(Counter::BlockingSnapshots, 1);
                }
                for _ in 0..compaction.blocking {
                    self.land_first(updater, opened.granule).await?;
                }
                self.nominate(opened.granule);
                Ok(())
            }
        }
    }

    fn launch_compaction(
        &mut self,
        opened: &Opened,
        place: &Place<W>,
        compaction: &Compaction,
    ) -> Result<(), Fault> {
        self.nomination
            .iter()
            .for_each(|nomination| nomination.cancel());
        let last_delta = match self.flights.back() {
            Some(last) => last.file.clone(),
            None => {
                let files = self.granule.files.borrow();
                let last = files.deltas.last().cloned();
                Eventual::ready(
                    last.ok_or_else(|| Fault::violated("a compaction follows delta files"))?,
                )
            }
        };
        let recompaction = Recompaction {
            granule: opened.granule,
            versions: compaction.versions,
            last_delta,
        };
        let (desk, place, granule) = (self.desk.clone(), place.clone(), self.granule.clone());
        let file = match compaction.permission {
            Permission::Unneeded => {
                Eventual::launch(compact_on_parent_feed(desk, place, granule, recompaction))
            }
            Permission::FromManager => {
                Eventual::launch(compact_with_permission(desk, place, granule, recompaction))
            }
        };
        self.flights.push_back(Flight {
            file,
            kind: Kind::Snapshot,
        });
        self.granule.reset_reads();
        Ok(())
    }
}

impl<W: World> Drop for Updating<W> {
    fn drop(&mut self) {
        self.close();
    }
}

async fn clean_up<W: World>(
    desk: Rc<Desk<W>>,
    granule: Rc<Granule<W>>,
    version: Version,
) -> Result<(), Fault> {
    let delay = desk.knobs.flush_cleanup_delay;
    match delay < 0.0 {
        true => Ok(()),
        false => {
            desk.world.pause(delay, Priority::DEFAULT_DELAY).await?;
            let demands = granule.flush_demand();
            if demands.get() < version && granule.progress.get().pending_delta < version {
                demands.set(version);
                desk.world.count(Counter::ForcedFlushes, 1);
            }
            Ok(())
        }
    }
}

async fn wait_until_committed<W: World>(
    desk: Rc<Desk<W>>,
    granule: Rc<Granule<W>>,
    version: Version,
) -> Result<(), Fault> {
    let known = desk.covering_grv(version);
    let coming = known.is_none().then(|| desk.grv.at_least(version));
    desk.grv_wanted().settle(Ok(()));
    let covering = match (known, coming) {
        (Some(known), _) => Ok(known),
        (None, Some(coming)) => coming.await.map(|()| desk.grv.get()),
        (None, None) => Err(Fault::violated("a read version is awaited")),
    }?;
    match covering >= version {
        true => Ok(()),
        false => Err(Fault::violated("the read version covers the file")),
    }?;
    let streamed = covering.min(Version(version.0 + desk.knobs.life_versions));
    granule.wait_for_feed(&desk.world, streamed).await?;
    granule.revise(|progress| progress.committed = progress.committed.max(version));
    Ok(())
}

async fn is_force_purged<W: World>(desk: &Desk<W>, granule: &Granule<W>) -> Result<bool, Fault> {
    persevere(
        &desk.world.database().begin(Dialect::Native),
        READER,
        async |transaction| {
            let purging = purging(transaction, &granule.range).await?;
            Ok(purging != Purging::Untouched)
        },
    )
    .await
}

pub async fn update<W: World>(
    desk: Rc<Desk<W>>,
    granule: Rc<Granule<W>>,
    opened: Eventual<Rc<Opened>>,
    place: Eventual<Place<W>>,
) -> Result<(), Fault> {
    let mut updating = Updating::new(desk.clone(), granule.clone());
    match updating.run(opened.clone(), place.clone()).await {
        Ok(()) => Ok(()),
        Err(fault) => {
            updating.close();
            let id = opened
                .outcome()
                .and_then(|opened| opened.as_ref().ok())
                .map_or(Uid::default(), |opened| Uid(opened.granule.0));
            match fault {
                Fault::CANCELLED => Err(fault),
                _ => {
                    granule.cancel();
                    explain(&desk, &granule, id, &updating, fault).await
                }
            }
        }
    }
}

async fn explain<W: World>(
    desk: &Rc<Desk<W>>,
    granule: &Granule<W>,
    id: Uid,
    updating: &Updating<W>,
    fault: Fault,
) -> Result<(), Fault> {
    let world = &desk.world;
    let named = |event: Event| {
        event
            .detail(c"Granule", &granule.range)
            .detail(c"GranuleID", id)
    };
    let expected = match fault.code {
        ErrorCode::GRANULE_ASSIGNMENT_CONFLICT => Some(c"GranuleAssignmentConflict"),
        ErrorCode::CHANGE_FEED_POPPED => Some(c"GranuleChangeFeedPopped"),
        ErrorCode::CHANGE_FEED_NOT_REGISTERED => Some(c"GranuleDestroyed"),
        _ => None,
    };
    match expected {
        Some(kind) => {
            world.report(named(Event::info(kind)));
            Ok(())
        }
        None => {
            world.count(Counter::UpdateErrors, 1);
            match may_reopen(fault) {
                true => {
                    let event = Event::info(c"GranuleFileUpdaterRetriableError");
                    world.report(named(event.because(fault)));
                    updating
                        .flights
                        .iter()
                        .rev()
                        .for_each(|flight| flight.file.cancel());
                    desk.reopenings.send(Assignment {
                        range: granule.range.clone(),
                        stamp: granule.continued.get(),
                        assigning: Assigning::Normal,
                    });
                    Err(fault)
                }
                false => {
                    let purged = fault.code == ErrorCode::FILE_NOT_FOUND
                        && is_force_purged(desk, granule).await?;
                    match purged {
                        true => {
                            world.report(
                                Event::info(c"GranuleFileUpdaterFileNotFoundForcePurge")
                                    .because(fault)
                                    .detail(c"KeyRange", &granule.range)
                                    .detail(c"GranuleID", id),
                            );
                            Ok(())
                        }
                        false => {
                            let event = Event::error(c"GranuleFileUpdaterUnexpectedError");
                            world.report(named(event.because(fault)));
                            desk.unexpected(fault)
                        }
                    }
                }
            }
        }
    }
}
