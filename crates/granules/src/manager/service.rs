use std::{cell::RefCell, rc::Rc};

use crustacean_backup::{
    database::{Database, Dialect, Transaction, persevere},
    uid::Uid,
    wire::Reader,
};
use crustacean_core::{address::Address, error::ErrorCode};
use crustacean_management::exclusion::Exclusion;
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Odds, Setting},
    priority::Priority,
    witness::witnessed,
};
use futures::{
    FutureExt,
    future::{Either, select},
    select_biased,
};

use crate::{
    depot::Opener,
    manager::{
        checking::{check_consistency, check_locks, dump_manifests, move_granules, truncate_logs},
        desk::{Desk, Mode, SYSTEM_WRITER},
        excavating::watch_purges,
        joining::seek_merges,
        ranging::watch_ranges,
        world::{Call, Knobs, Peer, Safety, Work, World},
    },
    manifest::Shelf,
    tenants::Source,
    worker::world::{Answer, Switch},
};

const CLUSTER: &[u8] = b"\xff/clusterIdKey";
const LAST_TENANT: &[u8] = b"\xff/tenant/lastId";
const REMOVED: Fault = Fault::genuine(ErrorCode::WORKER_REMOVED);

pub struct Offer {
    pub epoch: i64,
    pub source: Source,
    pub knobs: Knobs,
}

enum News<W: World> {
    Replaced,
    Called(Call<W>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Turn {
    Next,
    Last,
}

struct Tenure<W: World> {
    desk: Rc<Desk<W>>,
}

impl<W: World> Drop for Tenure<W> {
    fn drop(&mut self) {
        self.desk.abandon_endeavours();
        self.desk.crew.dismiss();
    }
}

async fn cluster_id<W: World>(world: &W, spin: f64) -> Result<Uid, Fault> {
    let transaction = world.database().begin(Dialect::ReadsItsWrites);
    let mut found = None;
    while found.is_none() {
        found = persevere(&transaction, SYSTEM_WRITER, async |transaction| {
            let stored = transaction.get(CLUSTER).await?;
            match stored {
                Some(stored) => Uid::read(&mut Reader::versioned(&stored)?).map(Some),
                None => {
                    world.pause(spin, Priority::BLOB_MANAGER).await?;
                    transaction.reset()?;
                    Ok(None)
                }
            }
        })
        .await?;
    }
    found.ok_or_else(|| Fault::violated("a cluster has an id"))
}

async fn check_uniqueness<W: World>(desk: &Desk<W>, epoch: i64) -> Result<(), Fault> {
    let world = &desk.world;
    match world.setting() {
        Setting::Real => Ok(()),
        Setting::Simulated => {
            let cluster = cluster_id(world, desk.knobs.spin_delay).await?;
            match world.register(cluster, epoch) {
                None => Ok(()),
                Some(former) => {
                    world.report(
                        Event::error(c"DuplicateBlobManagersAtEpoch")
                            .unnamed()
                            .detail(c"ClusterId", cluster)
                            .detail(c"Epoch", epoch)
                            .detail(c"BMID1", world.id())
                            .detail(c"BMID2", former),
                    );
                    Err(Fault::violated("one manager serves in each epoch"))
                }
            }
        }
    }
}

async fn watch_epoch<W: World>(desk: Rc<Desk<W>>, epoch: i64) -> Result<(), Fault> {
    let mut watching = Ok(());
    while watching.is_ok() {
        watching = match desk.world.elected_epoch() {
            Some(elected) if elected > epoch => Err(REMOVED),
            Some(_) | None => desk.world.cluster_changed().await,
        };
    }
    watching
}

async fn watch_tenants<W: World>(desk: Rc<Desk<W>>) -> Result<(), Fault> {
    let transaction = desk.world.database().begin(Dialect::ReadsItsWrites);
    let watch = RefCell::new(None);
    let mut watching = Ok(());
    while watching.is_ok() {
        watching = persevere(
            &transaction,
            SYSTEM_WRITER,
            async |transaction: &Work<W>| {
                desk.load_tenants(transaction).await?;
                let changed = Eventual::launch(transaction.watch(LAST_TENANT));
                drop(watch.replace(Some(changed.clone())));
                transaction.commit().await?;
                changed.await?;
                transaction.reset()
            },
        )
        .await;
    }
    watching
}

impl<W: World> Desk<W>
where
    <W::Opener as Opener>::Store: Shelf,
{
    fn enlist_crew(self: &Rc<Self>) {
        let crew = &self.crew;
        crew.rely_on(check_locks(self.clone()));
        crew.rely_on(watch_ranges(self.clone()));
        crew.rely_on(watch_tenants(self.clone()));
        crew.rely_on(watch_purges(self.clone()));
        if self.knobs.checking == Switch::On {
            crew.rely_on(check_consistency(self.clone()));
        }
        if self.knobs.merging == Switch::On {
            crew.rely_on(seek_merges(self.clone()));
        }
        if self.world.dumping() == Switch::On {
            crew.rely_on(dump_manifests(self.clone()));
            crew.rely_on(truncate_logs(self.clone()));
        }
        if self.stumbles(23, Odds::Usual) && self.mode.get() != Mode::Restoring {
            crew.rely_on(move_granules(self.clone()));
        }
    }

    async fn next_news(&self) -> Result<News<W>, Fault> {
        let mut replaced = self.replaced.promised().fuse();
        let mut calls = self.world.next_call().fuse();
        let mut failure = self.crew.failure().fuse();
        select_biased! {
            stepped = replaced => stepped.map(|()| News::Replaced),
            call = calls => call.map(News::Called),
            failed = failure => failed.and(Err(Fault::INTERNAL)),
        }
    }

    fn assess_safety(&self, exclusions: &[Exclusion]) -> Safety {
        let world = &self.world;
        world.report(Event::info(c"BMExclusionSafetyCheckBegin"));
        let addresses: Vec<Address> = self
            .peers
            .borrow()
            .iter()
            .map(|(_, peer)| peer.address())
            .collect();
        let safety = match addresses.is_empty() {
            true => {
                world.report(Event::info(c"BMExclusionSafetyCheckNoWorkers"));
                Safety::Unsafe
            }
            false => {
                let remaining = addresses
                    .iter()
                    .filter(|address| !exclusions.iter().any(|spot| spot.excludes(address)))
                    .count();
                let event = Event::info(c"BMExclusionSafetyChecked");
                world.report(event.detail(c"RemainingWorkers", remaining));
                match remaining {
                    0 => Safety::Unsafe,
                    _ => Safety::Safe,
                }
            }
        };
        world.report(Event::info(c"BMExclusionSafetyCheckEnd"));
        safety
    }

    async fn handle(self: &Rc<Self>, call: Call<W>, epoch: i64) -> Result<Turn, Fault> {
        let farewell = |kind, by: Uid| {
            let event = Event::info(kind).detail(c"Epoch", epoch);
            self.world.report(event.detail(c"ReqID", by));
        };
        match call {
            Call::Halt(by, answer) => {
                answer.send(Ok(()));
                farewell(c"BlobManagerHalted", by);
                Ok(Turn::Last)
            }
            Call::HaltGranules(by, answer) => {
                let halting = self.halt_everyone().boxed_local();
                match select(halting, self.crew.failure()).await {
                    Either::Left((halted, _)) => halted,
                    Either::Right((failed, _)) => failed,
                }?;
                answer.send(Ok(()));
                farewell(c"BlobGranulesHalted", by);
                Ok(Turn::Last)
            }
            Call::Exclude(exclusions, answer) => {
                answer.send(Ok(self.assess_safety(&exclusions)));
                Ok(Turn::Next)
            }
            Call::CountBlocked(answer) => {
                answer.send(Ok(self.blocked()));
                Ok(Turn::Next)
            }
        }
    }

    async fn preside(self: &Rc<Self>, epoch: i64) -> Result<(), Fault> {
        self.world.open_recruitment();
        self.crew.rely_on(self.clone().recruit());
        self.crew.rely_on(watch_epoch(self.clone(), epoch));
        let recovered = {
            let mut recovery = self.recover().boxed_local().fuse();
            let mut failure = self.crew.failure().fuse();
            let mut replaced = self.replaced.promised().fuse();
            select_biased! {
                recovered = recovery => recovered,
                failed = failure => failed,
                stepped = replaced => stepped,
            }
        };
        match self.is_replaced() {
            true => self.replaced.promised().await,
            false => recovered,
        }?;
        self.enlist_crew();
        let mut turn = Turn::Next;
        while turn == Turn::Next {
            turn = match self.next_news().await? {
                News::Called(call) => self.handle(call, epoch).await?,
                News::Replaced => {
                    let event = Event::info(c"BlobManagerReplaced");
                    self.world.report(event.detail(c"Epoch", epoch));
                    self.world.pause(0.0, Priority::DEFAULT_DELAY).await?;
                    Turn::Last
                }
            };
        }
        Ok(())
    }
}

pub async fn serve<W: World>(world: W, offer: Offer) -> Result<(), Fault>
where
    <W::Opener as Opener>::Store: Shelf,
{
    let Offer {
        epoch,
        source,
        knobs,
    } = offer;
    let desk = Rc::new(Desk::new(world, knobs, source, epoch));
    let tenure = Tenure { desk: desk.clone() };
    check_uniqueness(&desk, epoch).await?;
    let world = &desk.world;
    world.report(Event::info(c"BlobManagerInit").detail(c"Epoch", epoch));
    let died = |fault| world.report(Event::info(c"BlobManagerDied").because(fault));
    let presided = witnessed(died, desk.preside(epoch)).await;
    drop(tenure);
    match presided {
        Err(Fault::CANCELLED) => Err(Fault::CANCELLED),
        Ok(()) | Err(_) => Ok(()),
    }
}
