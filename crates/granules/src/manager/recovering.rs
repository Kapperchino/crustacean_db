use std::{cell::RefCell, collections::BTreeSet, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    database::{
        Database, Dialect, Isolation, Privilege, Row, Rows, Selection, Transaction, persevere,
    },
    uid::Uid,
};
use crustacean_blob::{
    evaluation::Stamp,
    migration::Phase,
    recovery::{Reconciliation, Settlement},
    territory::Standing,
    workforce::WorkerId,
};
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
};
use crustacean_runtime::{
    event::Event, eventual::Eventual, fault::Fault, host::Odds, priority::Priority,
    promise::Promise,
};

use crate::{
    depot::Opener,
    manager::{
        desk::{Desk, Mode, REPLACED, SYSTEM_WRITER},
        ledger::{MERGE_BOUNDARIES, Merge, PURGED, UNPURGED, every_merge, section, unplaced},
        world::{Keeping, Peer, Work, World},
    },
    manifest::{Archive, Shelf},
    migrating::user_keys,
    records::{FORCE_PURGED, MANAGER_EPOCH, MAPPING, decoded_epoch, decoded_owner, encoded_epoch},
    regions::assign,
    restoration::{Restoration, Status},
    tenants::stored_listings,
    worker::world::Switch,
};

const PLENTY: i32 = 10_000;
const FIRST_EPOCH: i64 = 1;
const MISSING_DATA: ErrorCode = ErrorCode(2363);
const INVALID_LOCATION: Fault = Fault::genuine(ErrorCode(2386));
const MISSING_MANIFEST: ErrorCode = ErrorCode(2388);
const EPOCH_WRITER: &[Privilege] = &[Privilege::SystemKeys, Privilege::FirstInLine];

struct Span {
    range: KeyRange,
    value: Bytes,
}

struct Settled {
    granules: usize,
    assigned: usize,
}

struct Page {
    rows: Vec<Row>,
    following: Option<KeyRange>,
}

fn following(rows: &Rows, remaining: &KeyRange) -> Option<KeyRange> {
    match rows {
        Rows::Complete(_) => None,
        Rows::Limited(rows) if rows.len() <= 1 => None,
        Rows::Limited(rows) => rows.last().map(|last| remaining.since(&last.key)),
    }
}

impl<W: World> Desk<W>
where
    <W::Opener as Opener>::Store: Shelf,
{
    pub fn archive(&self) -> Option<Archive<W, W::Database, W::Opener>> {
        let connection = self.manifests.borrow().clone();
        connection.map(|connection| Archive {
            host: self.world.clone(),
            database: self.world.database().clone(),
            connection,
            knobs: self.knobs.manifests.clone(),
        })
    }

    fn restoration(&self) -> Restoration<W, W::Database> {
        Restoration {
            host: self.world.clone(),
            database: self.world.database().clone(),
            range: user_keys(),
            page: self.knobs.manifests.page,
        }
    }

    async fn advance_epoch(&self, epoch: i64) -> Result<(), Fault> {
        let transaction = self.world.database().begin(Dialect::ReadsItsWrites);
        persevere(&transaction, EPOCH_WRITER, async |transaction| {
            let stored = transaction.get(MANAGER_EPOCH).await?;
            let former = stored.as_deref().map(decoded_epoch).transpose()?;
            if former.unwrap_or(FIRST_EPOCH) < epoch {
                transaction.set(MANAGER_EPOCH, &encoded_epoch(epoch))?;
                transaction.commit().await?;
                let event = Event::info(c"BlobManagerEpoc").unnamed();
                self.world.report(event.detail(c"Epoch", epoch));
                self.epoch.set(epoch);
            }
            Ok(())
        })
        .await
    }

    async fn load_manifest(
        &self,
        archive: &Archive<W, W::Database, W::Opener>,
        restoration: &Restoration<W, W::Database>,
    ) -> Result<(), Fault> {
        archive.load().await?;
        let epoch = archive.latest_epoch().await?;
        self.advance_epoch(epoch + 1).await?;
        restoration
            .advance(
                Status::from(Phase::LoadedManifest),
                Some(Phase::LoadingManifest),
            )
            .await?;
        self.world.report(Event::info(c"BlobManifestLoaded"));
        Ok(())
    }

    async fn restore(&self, restoration: &Restoration<W, W::Database>) -> Result<(), Fault> {
        let archive = self.archive().ok_or_else(|| {
            let event = Event::error(c"InvalidBlobManifestUrl").unnamed();
            let url = &self.knobs.manifests.location;
            self.world.report(event.detail(c"Url", url));
            INVALID_LOCATION
        })?;
        let progress = restoration.progress().await?;
        let status = progress
            .map(|progress| progress.status)
            .ok_or_else(|| Fault::violated("a restore is under way"))?;
        if let Some(Phase::StartingMigrator | Phase::LoadingManifest) = status.phase() {
            restoration
                .advance(Status::from(Phase::LoadingManifest), None)
                .await?;
            match self.load_manifest(&archive, restoration).await {
                Ok(()) => Ok(()),
                Err(fault) if ![MISSING_DATA, MISSING_MANIFEST].contains(&fault.code) => Err(fault),
                Err(fault) => {
                    self.world.report(
                        Event::info(c"ManifestLoadError")
                            .because(fault)
                            .detail(c"Phase", i64::from(status.phase)),
                    );
                    let reason = self.world.explain(fault);
                    let message = format!("Manifest loading error '{reason}'");
                    restoration
                        .advance(Status::failed(message.into()), None)
                        .await
                }
            }?;
        }
        Ok(())
    }

    async fn check_restore(&self) -> Result<(), Fault> {
        let restoration = self.restoration();
        match restoration.is_running().await? {
            false => Ok(()),
            true => {
                self.mode.set(Mode::Restoring);
                self.restore(&restoration).await
            }
        }
    }

    pub async fn recover(self: &Rc<Self>) -> Result<(), Fault> {
        let world = &self.world;
        let started = world.now();
        let listed = Promise::default();
        let rejoining = match self.knobs.disks {
            Switch::On => self.knobs.rejoin_seconds,
            Switch::Off => 0.0,
        };
        let rejoined = Eventual::launch(world.pause(rejoining, Priority::DEFAULT_DELAY));
        self.crew.rely_on(self.clone().survey_peers(listed.clone()));
        listed.promised().await?;
        let starting: Vec<W::Peer> = self
            .peers
            .borrow()
            .iter()
            .map(|(_, peer)| peer.clone())
            .collect();
        self.recruiting.fire();
        self.open_stores()?;
        self.check_restore().await?;
        let transaction = world.database().begin(Dialect::ReadsItsWrites);
        self.prepare_purges(&transaction).await?;
        match self.epoch.get() {
            FIRST_EPOCH => {
                self.recovered.settle(Ok(()));
                Ok(())
            }
            _ => {
                let purges = Eventual::launch(self.clone().load_purges());
                let merges = Eventual::launch(self.clone().resume_merges(purges.clone()));
                world.pause(0.0, Priority::DEFAULT_DELAY).await?;
                let mut reconciliation = Reconciliation::default();
                let rows = self.row_limit(9, 2);
                self.ask_holdings(&starting, &mut reconciliation).await?;
                self.read_mapping(&transaction, rows, &mut reconciliation)
                    .await?;
                purges.await?;
                merges.await?;
                transaction.reset()?;
                persevere(&transaction, SYSTEM_WRITER, async |transaction| {
                    self.check_lock(transaction).await?;
                    transaction.commit().await
                })
                .await?;
                self.risk_replacement(10)?;
                rejoined.await?;
                let revoked = reconciliation.outdated().len();
                let settled = self.settle(&reconciliation)?;
                transaction.reset()?;
                persevere(&transaction, SYSTEM_WRITER, async |transaction| {
                    self.load_tenants(transaction).await
                })
                .await?;
                self.load_boundaries().await?;
                world.report(
                    self.event(c"BlobManagerRecovered")
                        .detail(c"Duration", world.now() - started)
                        .detail(c"Granules", settled.granules)
                        .detail(c"Assigned", settled.assigned)
                        .detail(c"Revoked", revoked),
                );
                self.recovered.settle(Ok(()));
                self.risk_replacement(11)
            }
        }
    }
}

impl<W: World> Desk<W> {
    fn risk_replacement(&self, number: u32) -> Result<(), Fault> {
        match self.stumbles(number, Odds::Usual) && self.injects_restart() {
            true => Err(REPLACED),
            false => Ok(()),
        }
    }

    fn row_limit(&self, number: u32, least: i64) -> i32 {
        match self.stumbles(number, Odds::Usual) {
            true => self.world.between(least..10) as i32,
            false => PLENTY,
        }
    }

    async fn prepare_purges(&self, transaction: &Work<W>) -> Result<(), Fault> {
        persevere(transaction, SYSTEM_WRITER, async |transaction| {
            let known = transaction.scan(&section(FORCE_PURGED), 1).await?;
            if known.every().is_empty() {
                self.check_lock(transaction).await?;
                let unpurged = Bytes::from_static(UNPURGED);
                assign(transaction.clone(), FORCE_PURGED, user_keys(), unpurged).await?;
                transaction.commit().await?;
                transaction.reset()?;
            }
            Ok(())
        })
        .await
    }

    async fn each_span(
        &self,
        transaction: &Work<W>,
        prefix: &'static [u8],
        rows: i32,
        mut examine: impl FnMut(Span) -> Result<(), Fault>,
    ) -> Result<(), Fault> {
        let mut remaining = Some(section(prefix));
        while let Some(range) = remaining {
            let selection = Selection {
                rows: Some(rows),
                least_rows: 2,
                isolation: Isolation::Serializable,
                ..Selection::from(&range)
            };
            let page = persevere(transaction, SYSTEM_WRITER, async |transaction| {
                let rows = transaction.select(&selection).await?;
                Ok(Page {
                    following: following(&rows, &range),
                    rows: rows.every(),
                })
            })
            .await?;
            for pair in page.rows.windows(2) {
                let begin = unplaced(prefix, &pair[0].key)?;
                let end = unplaced(prefix, &pair[1].key)?;
                examine(Span {
                    range: KeyRange::new(begin, end).map_err(Fault::genuine)?,
                    value: pair[0].value.clone(),
                })?;
            }
            remaining = page.following;
        }
        Ok(())
    }

    async fn load_purges(self: Rc<Self>) -> Result<(), Fault> {
        let transaction = self.world.database().begin(Dialect::ReadsItsWrites);
        let rows = self.row_limit(12, 2);
        self.each_span(&transaction, FORCE_PURGED, rows, |span| {
            if span.value == PURGED {
                self.tell(|manager| manager.purge(&span.range));
            }
            Ok(())
        })
        .await
    }

    fn resume_merge(self: &Rc<Self>, merge: Merge) -> Result<(), Fault> {
        let (range, since) = (merge.range.clone(), merge.since);
        match self.is_merging(&range) {
            true => Err(Fault::violated("a stored merge is not running")),
            false => Ok(()),
        }?;
        let kind = c"UnexpectedErrorResumeGranuleMerge";
        let finishing = self.clone().finish_merge(merge);
        self.crew
            .rely_on(self.clone().observe_merge(range.clone(), kind, finishing));
        self.tell(|manager| manager.resume_merge(&range, since))
            .map_err(Fault::genuine)?;
        self.supersede_evaluation(&range, None);
        Ok(())
    }

    async fn resume_merges(self: Rc<Self>, purges: Eventual<()>) -> Result<(), Fault> {
        let transaction = self.world.database().begin(Dialect::ReadsItsWrites);
        purges.await?;
        let limit = self.row_limit(13, 1) as usize;
        let remaining = RefCell::new(every_merge());
        let mut anything = true;
        while anything {
            anything = persevere(&transaction, SYSTEM_WRITER, async |transaction| {
                let range = remaining.borrow().clone();
                let rows = transaction.scan(&range, limit).await?;
                let limited = matches!(rows, Rows::Limited(_));
                let rows = rows.every();
                let mut cleaning = Vec::new();
                for row in &rows {
                    let merge = Merge::decoded(row)?;
                    match self.is_purging(&merge.range) {
                        true => {
                            let desk = self.clone();
                            let native = self.world.beneath(transaction);
                            cleaning.push(Eventual::launch(async move {
                                desk.destroy_feed(&native, merge.granule, &merge.range)
                                    .await
                            }));
                        }
                        false => self.resume_merge(merge)?,
                    }
                }
                if let (true, Some(last)) = (limited, rows.last()) {
                    remaining.replace(range.since(&successor(&last.key)));
                }
                if !cleaning.is_empty() {
                    Eventual::<()>::all(cleaning).await?;
                    transaction.commit().await?;
                    transaction.reset()?;
                }
                Ok(limited)
            })
            .await?;
        }
        Ok(())
    }

    async fn load_boundaries(&self) -> Result<(), Fault> {
        let transaction = self.world.database().begin(Dialect::ReadsItsWrites);
        let limit = self.row_limit(14, 2) as usize;
        let mut remaining = Some(section(MERGE_BOUNDARIES));
        while let Some(range) = remaining {
            let rows = persevere(&transaction, SYSTEM_WRITER, async |transaction| {
                transaction.scan(&range, limit).await
            })
            .await?;
            let limited = matches!(rows, Rows::Limited(_));
            let rows = rows.every();
            let boundaries = rows
                .iter()
                .map(|row| unplaced(MERGE_BOUNDARIES, &row.key))
                .collect::<Result<Vec<_>, _>>()?;
            self.soften(boundaries.iter());
            remaining = rows
                .last()
                .filter(|_| limited)
                .map(|last| range.since(&successor(&last.key)));
        }
        Ok(())
    }

    fn note_blobbed(&self, range: &KeyRange) {
        self.tell(|manager| manager.territory.note(range, Standing::Blobbed));
    }

    async fn ask_holdings(
        &self,
        peers: &[W::Peer],
        reconciliation: &mut Reconciliation,
    ) -> Result<(), Fault> {
        let answers: Vec<_> = peers
            .iter()
            .map(|peer| (WorkerId(peer.id().0), peer.holdings(self.epoch.get())))
            .collect();
        for (worker, answer) in answers {
            if let Some(holdings) = answer.await? {
                let count = holdings.len() as i64;
                for held in holdings {
                    self.note_blobbed(&held.range);
                    reconciliation
                        .report(held.range, worker, held.stamp)
                        .map_err(Fault::genuine)?;
                }
                self.tell(|manager| manager.workforce.weigh(worker, count));
            }
        }
        Ok(())
    }

    async fn read_mapping(
        &self,
        transaction: &Work<W>,
        rows: i32,
        reconciliation: &mut Reconciliation,
    ) -> Result<(), Fault> {
        let recorded = Stamp {
            epoch: i64::MAX,
            seqno: 0,
        };
        self.each_span(transaction, MAPPING, rows, |span| {
            if !span.value.is_empty() {
                let owner = WorkerId(decoded_owner(&span.value)?.0);
                reconciliation
                    .report(span.range.clone(), owner, recorded)
                    .map_err(Fault::genuine)?;
                self.note_blobbed(&span.range);
            }
            Ok(())
        })
        .await
    }

    fn settle(self: &Rc<Self>, reconciliation: &Reconciliation) -> Result<Settled, Fault> {
        let present: BTreeSet<WorkerId> = self
            .peers
            .borrow()
            .keys()
            .map(|worker| WorkerId(worker.0))
            .collect();
        let settlements = reconciliation.settlements();
        reconciliation.outdated().iter().for_each(|holding| {
            self.revoke_from(&holding.range, Uid(holding.worker.0), Keeping::Kept);
        });
        let mut assigned = 0;
        for Settlement { range, claim } in &settlements {
            self.tell(|manager| manager.adopt(range, claim.worker));
            let unattended = claim.worker == WorkerId::NOBODY
                || claim.stamp.epoch == 0
                || !present.contains(&claim.worker);
            if unattended {
                let former = match claim.worker == WorkerId::NOBODY {
                    true => claim.affinity,
                    false => claim.worker,
                };
                let heir = self.heir_of(Uid(former.0));
                let epoch = self.epoch.get();
                self.tell(|manager| manager.guard_recovered(range, epoch));
                self.supersede_evaluation(range, None);
                let heir = Some(heir).filter(|heir| self.peers.borrow().contains(heir));
                self.assign(range, heir)?;
                assigned += 1;
            }
        }
        Ok(Settled {
            granules: settlements.len(),
            assigned,
        })
    }

    pub async fn load_tenants(&self, transaction: &Work<W>) -> Result<(), Fault> {
        let listings = stored_listings(transaction, self.knobs.most_tenants).await?;
        self.tenants.add(listings);
        Ok(())
    }
}
