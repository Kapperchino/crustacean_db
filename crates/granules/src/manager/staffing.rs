use std::rc::Rc;

use crustacean_backup::{
    database::{Database, Dialect, Privilege, Row, Transaction, persevere},
    uid::Uid,
};
use crustacean_blob::workforce::WorkerId;
use crustacean_core::{address::Address, error::ErrorCode, key::KeyRange};
use crustacean_management::{exclusion::Exclusion, office::Office};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    priority::Priority,
    promise::Promise,
};
use futures::{FutureExt, select_biased};

use crate::{
    manager::{
        desk::{Desk, REPLACED},
        ledger::{Affinity, every_affinity, every_worker},
        world::{Candidate, Keeping, Order, Peer, Statuses, World},
    },
    records::worker_key,
    worker::world::{Encryption, Switch},
};

const LISTER: &[Privilege] = &[
    Privilege::FirstInLine,
    Privilege::ReadSystemKeys,
    Privilege::LockAware,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Enrollment {
    Registered,
    Extraneous,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Watch {
    Watching,
    Lost,
}

struct Requesting<'a, W: World>(&'a W);

impl<W: World> Drop for Requesting<'_, W> {
    fn drop(&mut self) {
        self.0.forget_request();
    }
}

enum Recruiting<W: World> {
    Found(W::Candidate),
    Moved,
    Stirred,
    TimedOut,
}

impl<W: World> Desk<W> {
    async fn listed(&self, range: KeyRange) -> Result<Vec<Row>, Fault> {
        let transaction = self.world.database().begin(Dialect::Native);
        let rows = persevere(&transaction, LISTER, async |transaction| {
            transaction.scan(&range, self.knobs.many).await
        })
        .await?;
        rows.complete()
    }

    async fn listed_peers(&self) -> Result<Vec<W::Peer>, Fault> {
        let rows = self.listed(every_worker()).await?;
        rows.iter().map(|row| self.world.peer(&row.value)).collect()
    }

    async fn deregister(self: Rc<Self>, worker: Uid) -> Result<(), Fault> {
        self.transact(Dialect::ReadsItsWrites, async |transaction| {
            self.check_lock(transaction).await?;
            let listing = KeyRange::single(worker_key(worker));
            transaction.guard_reads(&listing)?;
            transaction.clear(&listing)?;
            transaction.commit().await
        })
        .await
    }

    async fn halt(self: Rc<Self>, peer: W::Peer) -> Result<(), Fault> {
        match peer.halt(self.epoch.get(), self.world.id()).await {
            Err(Fault::CANCELLED) => Err(Fault::CANCELLED),
            Err(fault) if fault.code == REPLACED.code => {
                self.step_down();
                Err(fault)
            }
            Ok(()) | Err(_) => Ok(()),
        }
    }

    pub fn heir_of(&self, worker: Uid) -> Uid {
        let affinities = self.affinities.borrow();
        std::iter::successors(Some(worker), |worker| affinities.get(worker).copied())
            .last()
            .unwrap_or(worker)
    }

    async fn replace_peer(
        self: Rc<Self>,
        peer: W::Peer,
        enrollment: Enrollment,
    ) -> Result<(), Fault> {
        let worker = peer.id();
        self.world
            .report(self.event(c"KillBlobWorker").detail(c"WorkerId", worker));
        if enrollment == Enrollment::Registered {
            self.leaving.borrow_mut().insert(worker);
            self.tell(|manager| manager.workforce.dismiss(WorkerId(worker.0)));
            let former = self.peers.borrow_mut().remove(&worker);
            drop(former);
            self.count_peers();
            self.homes.borrow_mut().remove(&peer.home());
        }
        let deregistered = Eventual::launch(self.clone().deregister(worker));
        let ranges = self.ask(|manager| manager.owned_by(WorkerId(worker.0)));
        let heir = Some(self.heir_of(worker))
            .filter(|heir| *heir != worker && self.peers.borrow().contains(heir));
        ranges.iter().try_for_each(|range| {
            self.revoke(range, Keeping::Kept)?;
            self.assign(range, heir)
        })?;
        self.crew.rely_on(self.clone().halt(peer));
        deregistered.await?;
        self.restaffing.fire();
        if enrollment == Enrollment::Registered {
            self.leaving.borrow_mut().remove(&worker);
        }
        Ok(())
    }

    async fn hear(
        self: &Rc<Self>,
        worker: Uid,
        statuses: &impl Statuses,
        backoff: &std::cell::Cell<f64>,
    ) -> Result<(), Fault> {
        let mut heard = Ok(());
        while heard.is_ok() {
            let status = statuses.next().await?;
            backoff.set(self.knobs.first_backoff);
            heard = match status.continued.epoch > self.epoch.get() {
                true => {
                    self.step_down();
                    Err(REPLACED)
                }
                false => self.heed(worker, status),
            };
        }
        heard
    }

    async fn heed_reports(self: Rc<Self>, peer: W::Peer) -> Result<(), Fault> {
        self.recovered.promised().await?;
        self.world.pause(0.0, Priority::DEFAULT_DELAY).await?;
        let backoff = std::cell::Cell::new(self.knobs.first_backoff);
        let mut kept = None;
        let mut watch = Watch::Watching;
        while watch == Watch::Watching {
            let statuses = Rc::new(peer.follow(self.epoch.get()));
            drop(kept.replace(statuses.clone()));
            let heard = self.hear(peer.id(), &*statuses, &backoff).await;
            drop(statuses);
            let fault = heard.err().unwrap_or(REPLACED);
            watch = match fault.code {
                ErrorCode::OPERATION_CANCELLED | ErrorCode::BROKEN_PROMISE => Err(fault),
                ErrorCode::BLOB_MANAGER_REPLACED => {
                    self.step_down();
                    Ok(Watch::Lost)
                }
                ErrorCode::END_OF_STREAM => Err(Fault::violated("a worker's reports do not end")),
                ErrorCode::REQUEST_MAYBE_DELIVERED | ErrorCode::CONNECTION_FAILED => {
                    let seconds = backoff.get();
                    self.world.pause(seconds, Priority::DEFAULT_DELAY).await?;
                    let longer = seconds * self.knobs.backoff_growth;
                    backoff.set(longer.min(self.knobs.longest_backoff));
                    Ok(Watch::Watching)
                }
                _ => {
                    let kind = c"BlobManagerUnexpectedErrorStatusMonitoring";
                    Err(self.unexpected(self.alarm(Severity::Error, kind), fault))
                }
            }?;
        }
        Ok(())
    }

    pub fn is_excluded(&self, home: &Address) -> bool {
        self.world.excluded().contains(&Exclusion::of(home))
    }

    async fn lose(
        &self,
        peer: &W::Peer,
        failure: &Eventual<()>,
        reports: &Eventual<()>,
    ) -> Result<(), Fault> {
        let world = &self.world;
        let mut failure = failure.clone().into_future().fuse();
        let mut reports = reports.clone().into_future().fuse();
        let mut watch = Watch::Watching;
        let mut exclusions = async { Ok(()) }.boxed_local().fuse();
        while watch == Watch::Watching {
            watch = select_biased! {
                failed = failure => {
                    failed?;
                    if self.knobs.disks == Switch::On {
                        world.pause(self.knobs.rejoin_seconds, Priority::DEFAULT_DELAY).await?;
                    }
                    let event = Event::info(c"BlobWorkerFailed");
                    world.report(event.detail(c"BlobWorkerID", peer.id()));
                    Watch::Lost
                }
                heard = reports => {
                    heard?;
                    match self.is_replaced() {
                        true => Ok(()),
                        false => Err(Fault::violated("reports end when a manager is replaced")),
                    }?;
                    Watch::Lost
                }
                changed = exclusions => {
                    changed?;
                    match self.is_excluded(&peer.home()) {
                        true => {
                            world.report(
                                Event::info(c"BlobWorkerExcluded")
                                    .detail(c"BlobWorkerID", peer.id())
                                    .detail(c"Addr", peer.home().to_string()),
                            );
                            Watch::Lost
                        }
                        false => {
                            exclusions = world.exclusions_changed().fuse();
                            Watch::Watching
                        }
                    }
                }
            };
        }
        Ok(())
    }

    async fn oversee(self: Rc<Self>, peer: W::Peer) -> Result<(), Fault> {
        let failure = Eventual::launch(peer.failure());
        let reports = Eventual::launch(self.clone().heed_reports(peer.clone()));
        match self.lose(&peer, &failure, &reports).await {
            Ok(()) => Ok(()),
            Err(Fault::CANCELLED) => Err(Fault::CANCELLED),
            Err(fault) if fault.code == ErrorCode::BROKEN_PROMISE => Ok(()),
            Err(fault) => {
                let kind = c"BlobManagerUnexpectedErrorMonitorBW";
                Err(self.unexpected(self.alarm(Severity::Error, kind), fault))
            }
        }?;
        self.clone()
            .replace_peer(peer.clone(), Enrollment::Registered)
            .await?;
        drop((failure, reports));
        Ok(())
    }

    fn enroll(self: &Rc<Self>, peer: &W::Peer) {
        let worker = peer.id();
        self.homes.borrow_mut().insert(peer.home());
        self.peers.borrow_mut().insert(worker, peer.clone());
        self.count_peers();
        self.tell(|manager| manager.workforce.hire(WorkerId(worker.0)));
        self.crew.rely_on(self.clone().oversee(peer.clone()));
    }

    fn is_welcome(&self, peer: &W::Peer) -> bool {
        !self.homes.borrow().contains(&peer.home()) && self.world.is_near(peer)
    }

    fn is_unknown(&self, peer: &W::Peer) -> bool {
        !self.peers.borrow().contains(&peer.id())
    }

    fn dismiss(self: &Rc<Self>, peer: W::Peer) {
        self.crew
            .rely_on(self.clone().replace_peer(peer, Enrollment::Extraneous));
    }

    fn sort_out(self: &Rc<Self>, peers: &[W::Peer]) {
        for peer in peers {
            let excluded = self.is_excluded(&peer.home());
            let staying = !self.leaving.borrow().contains(&peer.id());
            if staying && self.is_welcome(peer) && !excluded {
                self.enroll(peer);
            } else if staying && self.is_unknown(peer) {
                self.world.report(
                    Event::info(c"KillingExtraneousBlobWorker")
                        .detail(c"WorkerId", peer.id())
                        .detail(c"Addr", peer.home().to_string())
                        .detail(c"FailedOrExcluded", i64::from(excluded)),
                );
                self.dismiss(peer.clone());
            }
        }
    }

    pub async fn survey_peers(self: Rc<Self>, listed: Promise<()>) -> Result<(), Fault> {
        let mut known = Vec::new();
        let mut surveying = Ok(());
        while surveying.is_ok() {
            let peers = self.listed_peers().await?;
            drop(std::mem::replace(&mut known, peers));
            let affinities = self.listed(every_affinity()).await?;
            let affinities = affinities
                .iter()
                .map(Affinity::decoded)
                .collect::<Result<Vec<_>, _>>()?;
            self.affinities.replace(
                affinities
                    .into_iter()
                    .map(|affinity| (affinity.predecessor, affinity.worker))
                    .collect(),
            );
            self.sort_out(&known);
            listed.settle(Ok(()));
            if !self.peers.borrow().is_empty() {
                self.announce_peers();
            }
            let seconds = self.knobs.listing_spacing;
            surveying = self.world.pause(seconds, Priority::DEFAULT_DELAY).await;
        }
        surveying
    }

    fn lives_here(&self, home: &Address) -> bool {
        let spot = Exclusion::of(home);
        let peers = self.peers.borrow();
        let mut homes = peers.iter().map(|(_, peer)| Exclusion::of(&peer.home()));
        homes.any(|known| known == spot) || self.recruiting_homes.borrow().contains(home)
    }

    async fn employ_at(
        self: &Rc<Self>,
        candidate: &W::Candidate,
        encryption: Encryption,
    ) -> Result<(), Fault> {
        let world = &self.world;
        let residence = candidate.residence();
        let office = world.office();
        let worker = office.unique_id();
        let order = Order {
            request: office.unique_id(),
            worker,
            encryption,
        };
        let event = |state: &'static str| {
            self.event(c"BMRecruiting")
                .detail(c"State", state)
                .detail(c"WorkerID", residence.worker)
                .detail(c"WorkerLocality", residence.locality.clone())
                .detail(c"Interf", worker)
                .detail(c"Addr", residence.address.to_string())
        };
        self.recruiting_homes.borrow_mut().insert(residence.home);
        world.report(event("Sending request to worker"));
        match candidate.employ(order).await {
            Ok(peer) => {
                let staying = !self.leaving.borrow().contains(&peer.id());
                if staying && self.is_welcome(&peer) {
                    self.enroll(&peer);
                } else if staying && self.is_unknown(&peer) {
                    self.dismiss(peer);
                }
                world.report(event("Finished request"));
                Ok(())
            }
            Err(Fault::CANCELLED) => Err(Fault::CANCELLED),
            Err(fault) => {
                let failed = Event::new(Severity::Warning, c"BMRecruitmentError").because(fault);
                world.report(failed.detail(c"Epoch", self.epoch.get()));
                match fault.code {
                    ErrorCode::RECRUITMENT_FAILED | ErrorCode::REQUEST_MAYBE_DELIVERED => {
                        let seconds = self.knobs.recruiting_delay;
                        world.pause(seconds, Priority::BLOB_MANAGER).await
                    }
                    _ => Err(fault),
                }
            }
        }?;
        self.recruiting_homes.borrow_mut().remove(&residence.home);
        Ok(())
    }

    async fn try_candidate(
        self: Rc<Self>,
        candidate: W::Candidate,
        encryption: Encryption,
    ) -> Result<(), Fault> {
        self.recruits.set(self.recruits.get() + 1);
        if !self.lives_here(&candidate.residence().home) {
            self.employ_at(&candidate, encryption).await?;
        }
        self.recruits.set(self.recruits.get() - 1);
        self.restaffing.fire();
        Ok(())
    }

    fn unwanted(&self) -> Vec<Exclusion> {
        let peers = self.peers.borrow();
        let homes = peers.iter().map(|(_, peer)| Exclusion::of(&peer.home()));
        let recruiting = self.recruiting_homes.borrow();
        homes
            .chain(recruiting.iter().map(Exclusion::of))
            .chain(self.world.excluded())
            .collect()
    }

    async fn recruiting_news(
        &self,
        awaited: Eventual<W::Candidate>,
    ) -> Result<Recruiting<W>, Fault> {
        let mut found = awaited.into_future().fuse();
        let mut moved = self.world.recruiter_changed().fuse();
        let mut restaffed = self.restaffing.output().next().fuse();
        let mut excluded = self.world.exclusions_changed().fuse();
        select_biased! {
            found = found => match found {
                Err(fault) if fault.code == ErrorCode::TIMED_OUT => Ok(Recruiting::TimedOut),
                found => found.map(Recruiting::Found),
            },
            moved = moved => moved.map(|()| Recruiting::Moved),
            restaffed = restaffed => restaffed.map(|()| Recruiting::Stirred),
            excluded = excluded => excluded.map(|()| Recruiting::Stirred),
        }
    }

    pub async fn recruit(self: Rc<Self>) -> Result<(), Fault> {
        let world = &self.world;
        self.recruiting.next().await?;
        let encryption = world.encryption().await?;
        let mut candidate: Option<Eventual<W::Candidate>> = None;
        let _requesting = Requesting(world);
        let mut asked = Vec::new();
        let mut recruiting = Ok(());
        while recruiting.is_ok() {
            let unwanted = self.unwanted();
            world.report(
                self.event(c"BMRecruiting")
                    .detail(c"ExcludedCount", unwanted.len())
                    .detail(c"State", "Sending request to CC"),
            );
            let current = candidate
                .clone()
                .filter(|candidate| !candidate.is_settled() && unwanted == asked);
            let awaited = current.unwrap_or_else(|| {
                asked = unwanted;
                Eventual::launch(world.recruit(&asked))
            });
            drop(candidate.replace(awaited.clone()));
            let rest = || world.pause(self.knobs.spin_delay, Priority::BLOB_MANAGER);
            recruiting = match self.recruiting_news(awaited).await? {
                Recruiting::Found(found) => {
                    let trial = self.clone().try_candidate(found, encryption);
                    self.crew.rely_on(trial);
                    rest().await
                }
                Recruiting::Moved => {
                    drop(candidate.take());
                    rest().await
                }
                Recruiting::Stirred => rest().await,
                Recruiting::TimedOut => Ok(()),
            };
        }
        recruiting
    }

    pub async fn halt_everyone(self: &Rc<Self>) -> Result<(), Fault> {
        let peers = self.listed_peers().await?;
        let leaving: Vec<Eventual<()>> = peers
            .into_iter()
            .map(|peer| {
                self.crew.rely_on(self.clone().halt(peer.clone()));
                Eventual::launch(self.clone().deregister(peer.id()))
            })
            .collect();
        drop(leaving);
        Ok(())
    }
}
