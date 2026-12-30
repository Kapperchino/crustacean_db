use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Transaction, persevere, transact};
use crustacean_core::{key::KeyRange, tuple};
use crustacean_management::ranges::Boundary;
use crustacean_native_database::database::NativeDatabase;
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Hosted, Operation},
    promise::{Promise, Promised},
    trigger::Watched,
};
use crustacean_shard_movement::{
    distributor::realm::{
        Blueprint, Condition, Custom, Layout, Realm, RealmRules, Relic, Scale, Survey, Work,
    },
    enquiries::{await_print_signal, poll_lease},
    identity::Id,
    inventory::{Home, Inventory, ModeCheck, Request, Standing, take_inventory},
    lease::Lease,
    ownership::Ownership,
    partition::span,
    patrol::Desk,
    queue::whole,
    reasons::CONFIGURATION_CHANGED,
    records::MoveRecord,
    relocation::{Order, Restored, Task},
    scrub::desk::Opening,
    team::Team,
    territory::Wish,
    urgency::{Cause, Motive},
};
use crustacean_shard_teams::{
    builder::Side, portrait::print_portraits, roster::ServerId, steering::steer, tracker::Answer,
};
use crustacean_wire::interface::{database_info::RecoveryState, settings::StoreKind};
use futures::{FutureExt, TryFutureExt, future::try_join};

use super::{
    auditing::{AuditOffice, Audits},
    charter::Charter,
    collection::{Collection, Premises},
    database::MoveDatabase,
    gates::any_of,
    mover::{Depot, NativeMover},
    moving::{self, Fleet, relocate},
    portrait::Easel,
    resident::moved_id,
    steering::{Heritage, Rudder},
    stock::{NativeStock, Shelves},
    store::id,
    tenants::{Tenancy, rhythm},
    tracking::{Grounds, Observatory, tuning},
};
use crate::{household::Household, tray::Tray, voice::Voice};

const RANGES: &[u8] = b"\xff\x02/ddconfig/";
const TRIGGER: &[u8] = b"_changeTrigger";

#[derive(Default)]
struct Estate {
    inventory: Inventory,
    shelves: Shelves,
    relics: Vec<Relic>,
}

struct Era {
    ready: Promise<()>,
    withdrawn: Rc<Cell<Answer>>,
    expelled: Promise<ServerId>,
    ownership: Rc<RefCell<Ownership>>,
    orders: Rc<Tray<Order>>,
    counts: Rc<Tray<Promise<i32>>>,
    desk: Rc<Desk>,
    observatory: Option<Rc<Observatory>>,
    collections: Vec<Rc<Collection>>,
}

impl Default for Era {
    fn default() -> Self {
        Self {
            ready: Promise::default(),
            withdrawn: Rc::new(Cell::new(Answer::No)),
            expelled: Promise::default(),
            ownership: Rc::new(RefCell::new(Ownership::new(&whole()))),
            orders: Rc::default(),
            counts: Rc::default(),
            desk: Rc::default(),
            observatory: None,
            collections: Vec::new(),
        }
    }
}

struct Dominion {
    household: Rc<Household>,
    depot: Rc<Depot>,
    lease: Rc<Cell<Lease>>,
    audits: Audits,
    charter: RefCell<Option<Rc<Charter>>>,
    estate: RefCell<Estate>,
    era: RefCell<Era>,
    configuration: RefCell<Eventual<()>>,
    tenancy: Tenancy,
    crew: Rc<Crew>,
}

#[derive(Clone)]
pub struct NativeRealm(Rc<Dominion>);

impl Hosted for NativeRealm {
    type Host = Voice;

    fn host(&self) -> &Voice {
        self.0.depot.voice()
    }
}

async fn trigger(database: &NativeDatabase) -> Result<Option<Bytes>, Fault> {
    transact(database, async |transaction| {
        transaction.claim(Privilege::ReadSystemKeys)?;
        transaction.claim(Privilege::ReadLockAware)?;
        transaction.get(&trigger_key()).await
    })
    .await
}

fn trigger_key() -> Bytes {
    [RANGES, &tuple::bytes(TRIGGER)].concat().into()
}

async fn follow_configuration(
    voice: Voice,
    database: NativeDatabase,
    watching: Promise<()>,
) -> Result<(), Fault> {
    let known = trigger(&database).await?;
    let transaction = database.begin(Dialect::ReadsItsWrites);
    let privileges = [Privilege::SystemKeys, Privilege::LockAware];
    let mut current = known.clone();
    while current == known {
        current = persevere(&transaction, &privileges, async |transaction| {
            let stored = transaction.get(&trigger_key()).await?;
            let change = Eventual::launch(transaction.watch(&trigger_key()));
            transaction.commit().await?;
            watching.settle(Ok(()));
            if stored == known {
                change.into_future().await?;
            }
            transaction.reset()?;
            Ok(stored)
        })
        .await?;
    }
    voice.report(Event::info(c"DataDistributionConfigChanged").unnamed());
    Err(Fault::genuine(CONFIGURATION_CHANGED))
}

fn custom((begin, end): (&Boundary, &Boundary)) -> Custom {
    let shown =
        |number: Option<i32>| number.map_or("[not set]".to_owned(), |number| number.to_string());
    let settings = begin.settings;
    Custom {
        keys: span(&begin.key, &end.key),
        replicas: settings.replication.unwrap_or(0),
        description: format!(
            "replication={} teamID={}",
            shown(settings.replication),
            shown(settings.team)
        ),
    }
}

fn gap(begin: &Bytes, end: &Bytes) -> Option<Relic> {
    (begin < end).then(|| Relic {
        keys: span(begin, end),
        covered: None,
        condition: Condition::Vacant,
        destinations: Default::default(),
        description: MoveRecord::begun(Id::NONE).to_string(),
    })
}

fn relics(inventory: &Inventory) -> Vec<Relic> {
    let everything = whole();
    let moves = inventory.moves.values().map(|restored| Relic {
        keys: restored.record.range().clone(),
        covered: Some(restored.record.range().clone()),
        condition: match restored.standing {
            Standing::Underway => Condition::Underway,
            Standing::Cancelled => Condition::Cancelled,
        },
        destinations: restored.destinations.clone(),
        description: restored.record.to_string(),
    });
    let start = (Vec::new(), everything.begin().clone());
    let (mut relics, reached) = moves.fold(start, |(mut relics, reached), relic| {
        relics.extend(gap(&reached, relic.keys.begin()));
        let end = relic.keys.end().clone();
        relics.push(relic);
        (relics, end)
    });
    relics.extend(gap(&reached, everything.end()));
    relics
}

impl NativeRealm {
    pub fn new(household: &Rc<Household>, depot: &Rc<Depot>, crew: &Rc<Crew>) -> Self {
        let database = depot.database().0.clone();
        let lease = Rc::default();
        Self(Rc::new(Dominion {
            household: household.clone(),
            tenancy: Tenancy::new(depot.voice(), &database, rhythm(&household.knobs)),
            depot: depot.clone(),
            audits: Audits::new(AuditOffice::new(depot, &lease, crew)),
            lease,
            charter: RefCell::default(),
            estate: RefCell::default(),
            era: RefCell::default(),
            configuration: RefCell::new(Eventual::ready(())),
            crew: crew.clone(),
        }))
    }

    fn database(&self) -> NativeDatabase {
        self.0.depot.database().0.clone()
    }

    fn charter(&self) -> Rc<Charter> {
        let charter = self.0.charter.borrow().clone();
        charter.expect("the configuration has been read")
    }

    pub fn audits(&self) -> &Audits {
        &self.0.audits
    }

    pub fn tenancy(&self) -> &Tenancy {
        &self.0.tenancy
    }

    pub fn collection(&self, side: Side) -> Option<Rc<Collection>> {
        let era = self.0.era.borrow();
        let mut collections = era.collections.iter();
        collections.find(|known| known.side == side).cloned()
    }

    pub fn observatory(&self) -> Option<Rc<Observatory>> {
        self.0.era.borrow().observatory.clone()
    }

    fn observe(&self, regions: i32, none_healthy: &Rc<Watched<Answer>>) -> Rc<Observatory> {
        let ranges = self.0.estate.borrow().shelves.ranges.clone();
        let starts = ranges.iter().map(|boundary| boundary.key.clone());
        let first = whole().begin().clone();
        let end = whole().end().clone();
        let starts = [first].into_iter().chain(starts);
        let starts: BTreeSet<Bytes> = starts.filter(|start| *start < end).collect();
        let grounds = {
            let era = self.0.era.borrow();
            Grounds {
                voice: self.host().clone(),
                database: self.database(),
                ownership: era.ownership.clone(),
                orders: era.orders.clone(),
                ready: era.ready.clone(),
                none_healthy: none_healthy.clone(),
                withdrawn: era.withdrawn.clone(),
                settings: self.0.depot.settings().clone(),
                tuning: tuning(&self.0.household.knobs, regions),
                custom_starts: starts,
                desk: era.desk.clone(),
            }
        };
        let observatory = Observatory::open(grounds);
        self.0.era.borrow_mut().observatory = Some(observatory.clone());
        observatory
    }

    fn recovered(&self) -> Operation<()> {
        let household = self.0.household.clone();
        async move {
            let is_awaited = || {
                let news = household.news.get();
                let state = news.map(|news| news.0.recovery_state);
                state.is_none_or(|state| (state as i32) < RecoveryState::AllLogsRecruited as i32)
            };
            while is_awaited() {
                household.news.next_change().await?;
            }
            Ok(())
        }
        .boxed_local()
    }

    fn readiness(&self, side: Side) -> Promised<()> {
        let ready = self.0.era.borrow().ready.promised();
        match side {
            Side::Primary => ready,
            Side::Remote => {
                let both = try_join(ready, self.recovered()).map_ok(drop);
                Promised::launch(self.host(), both)
            }
        }
    }

    fn open_side(&self, side: Side, government: &Government) -> Rc<Collection> {
        let charter = self.charter();
        let home = |index: usize| {
            let datacenter = charter.datacenters.get(index).cloned();
            datacenter.map(Some).into_iter().collect::<Vec<_>>()
        };
        let observatory = Rc::downgrade(&government.observatory);
        let (included, others) = match side {
            Side::Primary if charter.is_remote() => (home(0), Some(home(1))),
            Side::Primary => (home(0), Some(Vec::new())),
            Side::Remote => (home(1), None),
        };
        let premises = {
            let ready = self.readiness(side);
            let era = self.0.era.borrow();
            Premises {
                household: self.0.household.clone(),
                mover: self.mover(),
                charter: charter.clone(),
                side,
                lease: self.0.lease.get(),
                included,
                others,
                ready,
                none_healthy: government.none_healthy(side),
                busy_repairing: government.busy_repairing.clone(),
                busy_wiggling: government.busy_wiggling.clone(),
                ownership: era.ownership.clone(),
                orders: era.orders.clone(),
                observatory,
                counts: era.counts.clone(),
                expelled: era.expelled.clone(),
                customs: self.0.estate.borrow().shelves.ranges.clone().into(),
            }
        };
        Collection::open(premises)
    }

    fn launch_side(&self, collection: &Rc<Collection>, government: &Government) {
        let estate = self.0.estate.borrow();
        let shelter = estate.inventory.healthy_zone.clone();
        let teams = match collection.side {
            Side::Primary => &estate.inventory.primary_teams,
            Side::Remote => &estate.inventory.remote_teams,
        };
        let heritage = Heritage {
            tenants: estate.shelves.everyone(),
            teams: teams.iter().cloned().collect(),
        };
        drop(estate);
        collection.shelter.set(shelter);
        let steering = steer(Rudder::new(collection, heritage));
        government.crew.add(self.supervised(steering));
        let mover = self.mover();
        let signal = Rc::new(move || await_print_signal(mover.clone()).boxed_local());
        government
            .crew
            .add(print_portraits(Easel::new(collection, signal)));
    }

    fn serve_orders(&self, government: &Government, mut collections: Vec<Rc<Collection>>) {
        let (orders, counts) = {
            let era = self.0.era.borrow();
            (era.orders.clone(), era.counts.clone())
        };
        let (crew, busy_repairing) = (&government.crew, &government.busy_repairing);
        collections.reverse();
        let charter = self.charter();
        crew.add(self.supervised(relocate(Fleet {
            depot: self.0.depot.clone(),
            lease: self.0.lease.get(),
            tuning: moving::tuning(
                &self.0.household.knobs,
                self.0.depot.settings().ranking.urgencies,
                charter.team_size,
                collections.len(),
            ),
            collections,
            observatory: government.observatory.clone(),
            orders,
            counts,
            busy_repairing: busy_repairing.clone(),
            busy_wiggling: government.busy_wiggling.clone(),
            sweepers: Rc::default(),
        })));
    }

    async fn report_failure(
        voice: Voice,
        work: impl Future<Output = Result<(), Fault>>,
    ) -> Result<(), Fault> {
        let expected = crustacean_shard_movement::office::EXPECTED_ENDS;
        work.await.inspect_err(|fault| {
            if !expected.contains(&fault.code) {
                voice.report(
                    Event::new(Severity::Error, c"DataDistributionPartFailed").because(*fault),
                );
            }
        })
    }

    fn supervised(
        &self,
        work: impl Future<Output = Result<(), Fault>> + 'static,
    ) -> impl Future<Output = Result<(), Fault>> + 'static {
        Self::report_failure(self.host().clone(), work)
    }

    fn moved_by(&self, index: usize) -> Id {
        let begin = self.relic(index).keys.begin().clone();
        let estate = self.0.estate.borrow();
        let restored = estate.inventory.moves.get(&begin);
        restored.map_or(Id::ANONYMOUS_MOVE, |restored| restored.record.id)
    }

    fn recovery(&self, index: usize, task: Task) -> Order {
        Order {
            keys: self.relic(index).keys,
            urgency: self.0.depot.settings().ranking.urgency(Motive::RecoverMove),
            task,
            mover: self.moved_by(index),
            cause: Cause::Other,
            motive: Motive::RecoverMove,
            trace: id(crustacean_wire::uid::Uid::default()),
        }
    }

    fn sides(&self) -> Vec<Side> {
        match self.charter().is_remote() {
            true => vec![Side::Remote, Side::Primary],
            false => vec![Side::Primary],
        }
    }
}

struct Government {
    crew: Crew,
    observatory: Rc<Observatory>,
    primary: Rc<Watched<Answer>>,
    remote: Rc<Watched<Answer>>,
    busy_repairing: Rc<Watched<Answer>>,
    busy_wiggling: Rc<Watched<Answer>>,
}

impl Government {
    fn none_healthy(&self, side: Side) -> Rc<Watched<Answer>> {
        match side {
            Side::Primary => self.primary.clone(),
            Side::Remote => self.remote.clone(),
        }
    }
}

fn state(answer: Answer) -> Rc<Watched<Answer>> {
    Rc::new(Watched::new(answer))
}

impl Realm for NativeRealm {
    type Mover = NativeMover;

    fn rules(&self) -> &RealmRules {
        &self.0.depot.settings().realm
    }

    fn mover(&self) -> NativeMover {
        NativeMover::new(&self.0.depot, Rc::default())
    }

    fn open_database(&self) -> MoveDatabase {
        self.0.depot.database().clone()
    }

    fn enlist(&self, work: Work) {
        self.0.crew.add(work);
    }

    fn hold(&self, lease: Lease) {
        self.0.lease.set(lease);
    }

    fn resume_audits(&self) {
        let audits = self.audits();
        match audits.open() {
            Opening::Closed => self.0.crew.add(audits.clone().resume()),
            Opening::Opened => {}
        }
    }

    fn watch_configuration(&self) -> Operation<()> {
        let watching = Promise::default();
        let watched = watching.promised();
        let following = follow_configuration(self.host().clone(), self.database(), watching);
        self.0.configuration.replace(Eventual::launch(following));
        watched.boxed_local()
    }

    fn blueprint(&self) -> Operation<Blueprint> {
        let realm = self.clone();
        async move {
            let database = realm.database();
            let goals = realm.0.depot.settings().goals;
            let charter = transact(&database, async |transaction| {
                transaction.claim(Privilege::ReadSystemKeys)?;
                transaction.claim(Privilege::ReadLockAware)?;
                transaction.claim(Privilege::FirstInLine)?;
                Charter::read(transaction, goals).await
            });
            let charter = Rc::new(charter.await?);
            realm.0.charter.replace(Some(charter.clone()));
            Ok(Blueprint {
                scale: Scale {
                    regions: charter.usable_regions,
                    team_size: charter.team_size as i32,
                },
                layout: match charter.engine {
                    StoreKind::SsdShardedRocksDb => Layout::Physical,
                    _ => Layout::Logical,
                },
                datacenters: charter.datacenters.clone(),
                description: charter.description(),
            })
        }
        .boxed_local()
    }

    fn survey(&self, remote: &[Option<Bytes>]) -> Operation<Survey> {
        let (realm, remote) = (self.clone(), remote.to_vec());
        async move {
            let stock = NativeStock::new(realm.0.depot.network(), &realm.database());
            let request = Request {
                lease: realm.0.lease.get(),
                remote_datacenters: remote,
                mode_check: ModeCheck::Respected,
            };
            let inventory = take_inventory(realm.mover(), stock.clone(), request).await?;
            let estate = Estate {
                relics: relics(&inventory),
                shelves: stock.shelves(),
                inventory,
            };
            let ranges = &estate.shelves.ranges;
            let survey = Survey {
                mode: estate.inventory.mode,
                homes: estate.inventory.homes.len(),
                moves: estate.relics.len(),
                customs: ranges
                    .iter()
                    .zip(ranges.iter().skip(1))
                    .map(custom)
                    .collect(),
                tombstones: estate.inventory.tombstones.clone(),
            };
            realm.0.estate.replace(estate);
            Ok(survey)
        }
        .boxed_local()
    }

    fn home(&self, index: usize) -> Home {
        self.0.estate.borrow().inventory.homes[index].clone()
    }

    fn relic(&self, index: usize) -> Relic {
        self.0.estate.borrow().relics[index].clone()
    }

    fn renew(&self) {
        let former = self.0.era.take();
        drop(former);
    }

    fn load_tenants(&self) -> Operation<()> {
        self.0.tenancy.build().boxed_local()
    }

    fn found(&self) {
        let ownership = Rc::new(RefCell::new(Ownership::new(&whole())));
        self.0.era.borrow_mut().ownership = ownership;
    }

    fn found_physical(&self, _: &KeyRange, _: &[Team], _: u64) {}

    fn define(&self, keys: &KeyRange) {
        let era = self.0.era.borrow();
        era.ownership.borrow_mut().define(keys);
    }

    fn assign(&self, keys: &KeyRange, teams: &[Team]) {
        let era = self.0.era.borrow();
        era.ownership.borrow_mut().reassign(keys, teams);
    }

    fn track_again(&self, keys: &KeyRange) {
        self.0.era.borrow().desk.restarts.send(keys.clone());
    }

    fn relocate(&self, wish: Wish) {
        let orders = self.0.era.borrow().orders.clone();
        orders.put(self.0.depot.settings().ranking.granted(&wish));
    }

    fn abandon(&self, index: usize) {
        let orders = self.0.era.borrow().orders.clone();
        orders.put(self.recovery(index, Task::Abandon));
    }

    fn restore(&self, index: usize) {
        let orders = self.0.era.borrow().orders.clone();
        let relic = self.relic(index);
        let mover = self.moved_by(index);
        let sources = {
            let estate = self.0.estate.borrow();
            let restored = estate.inventory.moves.get(relic.keys.begin());
            let sources = restored.map(|restored| restored.sources.primary.clone());
            sources.unwrap_or_default()
        };
        let restored = Restored {
            mover,
            sources: sources.into(),
            primary: relic.destinations.primary.into(),
            remote: relic.destinations.remote.into(),
            description: relic.description,
        };
        orders.put(self.recovery(index, Task::Resume(Rc::new(restored))));
    }

    fn govern(&self) -> Operation<()> {
        let charter = self.charter();
        let [primary, remote, busy_repairing, busy_wiggling] =
            [Answer::Yes, Answer::Yes, Answer::No, Answer::No].map(state);
        let any = match charter.is_remote() {
            true => state(Answer::Yes),
            false => primary.clone(),
        };
        let government = Government {
            crew: Crew::default(),
            observatory: self.observe(charter.usable_regions, &any),
            primary,
            remote,
            busy_repairing,
            busy_wiggling,
        };
        let crew = &government.crew;
        crew.add(self.0.configuration.borrow().clone().into_future());
        if charter.is_remote() {
            let states = [Side::Primary, Side::Remote].map(|side| government.none_healthy(side));
            crew.add(any_of(states.to_vec(), any));
        }
        crew.add(poll_lease(self.mover(), self.0.lease.get()));
        let homes = self.0.estate.borrow().inventory.homes.clone();
        let starts = homes.into_iter().map(|home| home.begin).collect();
        let watching = government.observatory.clone().watch(starts);
        crew.add(self.supervised(watching));
        self.0.tenancy.watch(crew);
        let collections = self.sides().into_iter();
        let collections: Vec<Rc<Collection>> = collections
            .map(|side| self.open_side(side, &government))
            .collect();
        if let [remote, primary] = &collections[..] {
            remote.meet(primary);
            primary.meet(remote);
        }
        self.0.era.borrow_mut().collections = collections.clone();
        collections
            .iter()
            .for_each(|collection| self.launch_side(collection, &government));
        self.serve_orders(&government, collections);
        async move {
            let failed = government.crew.failure().await;
            drop(government);
            failed
        }
        .boxed_local()
    }

    fn release_government(&self) {}

    fn withdraw_tracker(&self) {
        self.0.era.borrow().withdrawn.set(Answer::Yes);
    }

    fn failed_server(&self) -> Option<Id> {
        let expelled = self.0.era.borrow().expelled.promised().outcome();
        expelled.and_then(Result::ok).map(moved_id)
    }

    fn heirs(&self, failed: Id) -> Vec<Id> {
        let failed = super::collection::server_id_of(failed);
        let collections = self.0.era.borrow().collections.clone();
        let heirs = collections.iter().rev().flat_map(|collection| {
            let roster = collection.roster.borrow();
            roster.random_team_without(failed, &collection.voice)
        });
        heirs.map(moved_id).collect()
    }

    fn dissolve_teams(&self) {
        let collections = std::mem::take(&mut self.0.era.borrow_mut().collections);
        collections
            .iter()
            .for_each(|collection| collection.dissolve());
    }

    fn clear_shards(&self) {
        let observatory = self.0.era.borrow_mut().observatory.take();
        observatory
            .iter()
            .for_each(|observatory| observatory.clear());
    }

    fn clear_shards_slowly(&self) -> Operation<()> {
        self.clear_shards();
        async { Ok(()) }.boxed_local()
    }
}
