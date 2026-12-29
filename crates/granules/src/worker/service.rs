use std::{cell::Cell, rc::Rc};

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::Setting,
    priority::Priority,
    witness::witnessed,
};
use futures::{FutureExt, select_biased};

use crate::{
    depot::Connection,
    tenants::Source,
    worker::{
        assigning::{Client, assign, revoke},
        chores::{
            check_read_versions, crowd_memory, crowd_writes, drive_compactions, flush, register,
            watch_removal, watch_tenants,
        },
        desk::{Desk, Greeting, Shift, Standing},
        serving::read,
        world::{
            Answer, Assignment, Call, Counter, Disk, DiskFate, Encryption, Knobs, Manager, Switch,
            World,
        },
    },
};

const REPLACED: Fault = Fault::genuine(ErrorCode::BLOB_MANAGER_REPLACED);
const REMOVED: Fault = Fault::genuine(ErrorCode::WORKER_REMOVED);
const ANYONE: i64 = -1;
const FORCED_FULLNESS: f64 = 0.25;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Start {
    Recruited,
    Recovering,
}

pub struct Offer {
    pub start: Start,
    pub source: Source,
    pub location: Vec<u8>,
    pub knobs: Knobs,
}

enum News<W: World> {
    Called(Call<W>),
    Reopening(Assignment),
    Removed,
    Injected,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Turn {
    Next,
    Last,
}

struct Tenancy<W: World> {
    desk: Rc<Desk<W>>,
    removed: Option<Eventual<()>>,
}

impl<W: World> Drop for Tenancy<W> {
    fn drop(&mut self) {
        self.desk.shift.set(Shift::Leaving);
        self.desk.roster.clear();
        drop(self.removed.take());
        self.desk.crew.dismiss();
    }
}

impl<W: World> Desk<W> {
    fn admits(&self, epoch: i64) -> bool {
        self.standing(epoch) == Standing::Current
    }

    fn admits_anyone(&self, epoch: i64) -> bool {
        epoch == ANYONE || self.admits(epoch)
    }

    fn enlist_crew(self: &Rc<Self>) -> Eventual<()> {
        let world = &self.world;
        self.crew.rely_on(world.answer_health_checks());
        self.crew.rely_on(check_read_versions(self.clone()));
        self.crew.rely_on(watch_tenants(self.clone()));
        self.crew.rely_on(drive_compactions(self.clone()));
        let removed = Eventual::launch(watch_removal(self.clone()));
        let simulated = world.setting() == Setting::Simulated;
        if simulated && self.mishap(13, FORCED_FULLNESS) {
            self.crew.rely_on(crowd_writes(self.clone()));
        }
        if simulated && self.knobs.rejecting == Switch::On && self.mishap(14, FORCED_FULLNESS) {
            self.crew.rely_on(crowd_memory(self.clone()));
        }
        removed
    }

    async fn next_news(&self, removed: &Eventual<()>) -> Result<News<W>, Fault> {
        let world = &self.world;
        let mut granule_calls = world.next_granule_call().fuse();
        let mut reopenings = self.reopenings.next().boxed_local().fuse();
        let mut upkeep_calls = world.next_upkeep_call().fuse();
        let mut failure = self.crew.failure().fuse();
        let mut removed = removed.clone().into_future().fuse();
        let mut injected = self.injected.promised().fuse();
        let mut fatal = self.fatal.promised().fuse();
        select_biased! {
            call = granule_calls => call.map(News::Called),
            reopening = reopenings => Ok(News::Reopening(reopening)),
            call = upkeep_calls => call.map(News::Called),
            failed = failure => failed.and(Err(Fault::INTERNAL)),
            gone = removed => gone.map(|()| News::Removed),
            struck = injected => struck.map(|()| News::Injected),
            broken = fatal => broken.and(Err(Fault::INTERNAL)),
        }
    }

    fn follow(&self, epoch: i64, manager: W::Manager) {
        match self.standing(epoch) {
            Standing::Current => {
                let former = self.manager.get();
                former.refuse(Fault::genuine(ErrorCode::CONNECTION_FAILED));
                manager.limit();
                self.greeting.set(Greeting::Received);
                self.manager.set(manager);
                drop(former);
            }
            Standing::Outdated => manager.refuse(REPLACED),
        }
    }

    fn handle(self: &Rc<Self>, call: Call<W>) -> Turn {
        match call {
            Call::Read(request, answer) => {
                self.crew.rely_on(read(self.clone(), request, answer));
                Turn::Next
            }
            Call::Follow(epoch, manager) => {
                self.follow(epoch, manager);
                Turn::Next
            }
            Call::Assign(assignment, answer) => {
                self.world.count(Counter::AssignmentRequests, 1);
                match self.admits(assignment.stamp.epoch) {
                    true => {
                        let client = Client::Manager(answer);
                        self.crew.rely_on(assign(self.clone(), assignment, client));
                    }
                    false => answer.send(Err(REPLACED)),
                }
                Turn::Next
            }
            Call::Revoke(revocation, answer) => {
                match self.admits(revocation.stamp.epoch) {
                    true => revoke(self, &revocation, answer),
                    false => answer.send(Err(REPLACED)),
                }
                Turn::Next
            }
            Call::List(epoch, answer) => {
                answer.send(match self.admits_anyone(epoch) {
                    true => Ok(self.roster.held()),
                    false => Err(REPLACED),
                });
                Turn::Next
            }
            Call::Halt { epoch, by, answer } => match self.admits(epoch) {
                true => {
                    self.world.report(
                        Event::info(c"BlobWorkerHalted")
                            .detail(c"ReqID", by)
                            .detail(c"ManagerEpoch", epoch),
                    );
                    answer.send(Ok(()));
                    Turn::Last
                }
                false => {
                    answer.send(Err(REPLACED));
                    Turn::Next
                }
            },
            Call::MinimumVersion(latest, answer) => {
                let desired = (latest.0 as f64 - self.knobs.feed_lag) as i64;
                let desired = Version(desired.max(0));
                answer.send(Ok(self.world.minimum_version(latest, desired)));
                Turn::Next
            }
            Call::Flush(request, answer) => {
                match self.admits_anyone(request.epoch) {
                    true => self.crew.rely_on(flush(self.clone(), request, answer)),
                    false => answer.send(Err(REPLACED)),
                }
                Turn::Next
            }
        }
    }

    async fn work(self: &Rc<Self>, removed: Eventual<()>) -> Result<(), Fault> {
        let mut turn = Turn::Next;
        while turn == Turn::Next {
            turn = match self.next_news(&removed).await? {
                News::Called(call) => self.handle(call),
                News::Reopening(assignment) => {
                    self.crew
                        .rely_on(assign(self.clone(), assignment, Client::Ourselves));
                    Turn::Next
                }
                News::Removed => {
                    self.world.report(Event::info(c"BlobWorkerRemoved"));
                    Turn::Last
                }
                News::Injected => {
                    self.world.pause(0.0, Priority::DEFAULT_DELAY).await?;
                    self.world.report(Event::info(c"BlobWorkerSimRemoved"));
                    Turn::Last
                }
            };
        }
        Ok(())
    }

    async fn run(self: Rc<Self>) -> Result<(), Fault> {
        let mut tenancy = Tenancy {
            desk: self.clone(),
            removed: None,
        };
        let removed = self.enlist_crew();
        tenancy.removed = Some(removed.clone());
        let worked = self.work(removed).await;
        self.shift.set(Shift::Leaving);
        match worked {
            Ok(()) => {}
            Err(Fault::CANCELLED) => Err(Fault::CANCELLED)?,
            Err(fault) => self
                .world
                .report(Event::info(c"BlobWorkerDied").because(fault)),
        }
        self.roster.vacate();
        drop(tenancy);
        Err(REMOVED)
    }

    async fn learn_encryption(&self, mode: Eventual<Encryption>) -> Result<(), Fault> {
        let mode = mode.await?;
        self.encryption.set(mode);
        self.world
            .report(Event::info(c"BWEncryptionAtRestMode").detail(
                c"Mode",
                match mode {
                    Encryption::Disabled => "disabled",
                    Encryption::ClusterAware => "cluster_aware",
                    Encryption::DomainAware => "domain_aware",
                },
            ));
        self.world.report(Event::info(c"BlobWorkerInit"));
        Ok(())
    }

    fn connect(&self, offer: &Offer) -> Result<(), Fault> {
        match offer.source {
            Source::Tenant => Ok(()),
            Source::Shared => {
                let connection = Connection::at(self.world.opener(), &offer.location)?;
                self.shared.replace(Some(Rc::new(connection)));
                Ok(())
            }
        }
    }

    async fn start(self: &Rc<Self>, offer: &Offer) -> Result<(), Fault> {
        let encryption = Eventual::launch(self.world.encryption());
        if let Some(disk) = self.world.disk() {
            disk.open().await?;
            disk.remember(self.id());
            disk.commit().await?;
            disk.serve_client();
            self.world
                .report(Event::info(c"BlobWorkerStorageInitComplete"));
        }
        self.connect(offer)?;
        register(self, None).await?;
        self.world.announce(Ok(()));
        self.learn_encryption(encryption).await?;
        self.clone().run().await
    }

    async fn recover(self: &Rc<Self>, offer: &Offer) -> Result<(), Fault> {
        let disk = self
            .world
            .disk()
            .ok_or_else(|| Fault::violated("a recovering worker has a disk"))?;
        disk.open().await?;
        disk.commit().await?;
        disk.serve_client();
        let recalled = disk.recall().await?;
        let previous = recalled
            .filter(|_| self.knobs.disks == Switch::On)
            .ok_or(REMOVED)?;
        match previous == self.id() {
            true => Err(Fault::violated("a rebooted worker has a new name")),
            false => Ok(()),
        }?;
        if !self.world.is_announced() {
            self.world.announce(Ok(()));
        }
        let encryption = Eventual::launch(self.world.encryption());
        self.connect(offer)?;
        register(self, Some(self.world.affinity(previous))).await?;
        disk.remember(self.id());
        disk.commit().await?;
        self.learn_encryption(encryption).await?;
        self.clone().run().await
    }

    fn retire(&self, fault: Fault) -> Result<(), Fault> {
        let vacated = [ErrorCode::WORKER_REMOVED, ErrorCode::RECRUITMENT_FAILED];
        let vacated = vacated.contains(&fault.code);
        if let Some(disk) = self.world.disk() {
            disk.close(match vacated {
                true => DiskFate::Discarded,
                false => DiskFate::Kept,
            });
        }
        match vacated || fault.code == ErrorCode::FILE_NOT_FOUND || fault == Fault::CANCELLED {
            true => {
                self.world
                    .report(Event::info(c"BlobWorkerTerminated").because(fault));
                Ok(())
            }
            false => Err(fault),
        }
    }
}

pub async fn serve<W: World>(world: W, offer: Offer) -> Result<(), Fault> {
    let desk = Rc::new(Desk::new(world, offer.knobs, offer.source));
    let recovering = i64::from(offer.start == Start::Recovering);
    desk.world.report(
        Event::new(Severity::Info, c"BlobWorkerInitStart").detail(c"Recovering", recovering),
    );
    let farewell = Cell::new(Ok(()));
    let retiring = |fault| {
        if !desk.world.is_announced() {
            desk.world.announce(match offer.start {
                Start::Recruited => Err(Fault::genuine(ErrorCode::RECRUITMENT_FAILED)),
                Start::Recovering => Ok(()),
            });
        }
        farewell.set(desk.retire(fault));
    };
    let served = async {
        match offer.start {
            Start::Recruited => desk.start(&offer).await,
            Start::Recovering => desk.recover(&offer).await,
        }
    };
    match witnessed(retiring, served).await {
        Ok(()) => Ok(()),
        Err(_) => farewell.get(),
    }
}
