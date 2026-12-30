use std::{
    cell::{Cell, RefCell},
    collections::BTreeSet,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Transaction, persevere};
use crustacean_core::version::Version;
use crustacean_management::{
    exclusion::{Exclusion, STORED, Verdict, at, localities, servers},
    staff::workers,
};
use crustacean_native_database::{
    database::NativeDatabase, office::NativeOffice, transaction::NativeTransaction,
};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::Promised,
    trigger::{Trigger, Watched},
};
use crustacean_shard_movement::{
    enquiries::{claim_replicas, take_roster},
    mover::Mover,
};
use crustacean_shard_teams::{
    bulletins::{Acquaintance, Directory, Enrolment, Gate, Refuge, Registrar, Roll, Rolls, Siren},
    fitness::Ban,
    tracker::Answer,
};
use futures::{
    FutureExt,
    future::{select_all, try_join, try_join_all},
};

use super::{
    collection::Collection,
    resident::{Resident, server_id},
    stock::{NativeStock, Tenant},
    thinning::calm,
};
use crate::voice::Voice;

const PLACE_INTERVAL: f64 = 10.0;

#[derive(Default)]
struct Lists {
    excluded: RefCell<BTreeSet<Exclusion>>,
    failed: RefCell<BTreeSet<Exclusion>>,
    changed: Trigger,
}

impl Lists {
    fn of(&self, verdict: Verdict) -> &RefCell<BTreeSet<Exclusion>> {
        match verdict {
            Verdict::Excluded => &self.excluded,
            Verdict::Failed => &self.failed,
        }
    }

    fn has(&self, verdict: Verdict, address: &Exclusion) -> Answer {
        Answer::from(self.of(verdict).borrow().contains(address))
    }
}

struct Lookup {
    database: NativeDatabase,
    office: NativeOffice,
    lists: Rc<Lists>,
}

impl Lookup {
    async fn read(
        &self,
        transaction: &NativeTransaction,
        verdict: Verdict,
    ) -> Result<(BTreeSet<Exclusion>, usize), Fault> {
        let listed = servers(&self.office, transaction, verdict);
        let places = localities(&self.office, transaction, verdict);
        let (mut listed, places) = try_join(listed, places).await?;
        if !places.is_empty() {
            let workers = workers(&self.office, transaction).await?;
            places.iter().for_each(|place| {
                let found: BTreeSet<Exclusion> = at(&workers, place).collect();
                if found.is_empty() {
                    let kind = match verdict {
                        Verdict::Excluded => c"ExclusionTrackerLocalityNotFound",
                        Verdict::Failed => c"ExclusionTrackerFailedLocalityNotFound",
                    };
                    let missing = Event::new(Severity::Warning, kind).unnamed();
                    let name = String::from_utf8_lossy(place).into_owned();
                    self.database
                        .host()
                        .report(missing.detail(c"Locality", name));
                }
                listed.extend(found);
            });
        }
        Ok((listed, places.len()))
    }

    async fn look(&self, transaction: &NativeTransaction) -> Result<(), Fault> {
        let found = Verdict::EVERY.map(|verdict| self.read(transaction, verdict));
        let found = try_join_all(found).await?;
        let places: usize = found.iter().map(|(_, places)| places).sum();
        let changes = Verdict::EVERY.into_iter().zip(found);
        let changes = changes
            .map(|(verdict, (listed, _))| self.lists.of(verdict).replace(listed.clone()) != listed);
        if changes.filter(|changed| *changed).count() > 0 {
            self.lists.changed.fire();
        }
        let lists = Verdict::EVERY.into_iter();
        let lists = lists.flat_map(|verdict| [verdict.servers(), verdict.localities()]);
        let watches = lists.map(|list| transaction.watch(&[STORED, list.as_bytes()].concat()));
        let host = self.database.host().clone();
        let expired = (places > 0).then(|| host.pause(PLACE_INTERVAL, Priority::DEFAULT_DELAY));
        let changed: Vec<Operation<()>> = watches.chain(expired).collect();
        let changed = Eventual::launch(async move { select_all(changed).await.0 });
        transaction.commit().await?;
        changed.into_future().await?;
        transaction.reset()
    }
}

async fn follow_lists(lookup: Lookup) -> Result<(), Fault> {
    let transaction = lookup.database.begin(Dialect::ReadsItsWrites);
    let privileges = [
        Privilege::SystemKeys,
        Privilege::FirstInLine,
        Privilege::LockAware,
    ];
    loop {
        persevere(&transaction, &privileges, async |transaction| {
            lookup.look(transaction).await
        })
        .await?;
    }
}

pub struct Barrier {
    collection: Rc<Collection>,
    lists: Rc<Lists>,
    known: RefCell<Vec<Exclusion>>,
    excluded: RefCell<Vec<Exclusion>>,
    failed: RefCell<Vec<Exclusion>>,
    _following: Eventual<()>,
}

impl Barrier {
    pub fn new(collection: &Rc<Collection>) -> Self {
        let database = collection.mover.database().0.clone();
        let lists = Rc::new(Lists::default());
        let lookup = Lookup {
            office: NativeOffice::new(&database),
            database,
            lists: lists.clone(),
        };
        Self {
            collection: collection.clone(),
            lists,
            known: RefCell::default(),
            excluded: RefCell::default(),
            failed: RefCell::default(),
            _following: Eventual::launch(follow_lists(lookup)),
        }
    }

    fn address(&self, roll: Roll, place: usize) -> Exclusion {
        match roll {
            Roll::Known => self.known.borrow()[place],
            Roll::Excluded => self.excluded.borrow()[place],
            Roll::Failed => self.failed.borrow()[place],
        }
    }
}

impl Gate for Barrier {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn primary(&self) -> Answer {
        self.collection.primary()
    }

    fn changed(&self) -> Operation<()> {
        self.lists.changed.next().boxed_local()
    }

    fn open(&self) -> Rolls {
        let listed = |verdict| self.lists.of(verdict).borrow().iter().copied().collect();
        let known = self.collection.bans.borrow().keys().copied().collect();
        self.known.replace(known);
        self.excluded.replace(listed(Verdict::Excluded));
        self.failed.replace(listed(Verdict::Failed));
        Rolls {
            known: self.known.borrow().len(),
            excluded: self.excluded.borrow().len(),
            failed: self.failed.borrow().len(),
        }
    }

    fn enrolment(&self, roll: Roll, place: usize) -> Enrolment {
        let address = self.address(roll, place);
        Enrolment {
            excluded: self.lists.has(Verdict::Excluded, &address),
            failed: self.lists.has(Verdict::Failed, &address),
            ban: self.collection.ban_of(address).get(),
        }
    }

    fn ban(&self, roll: Roll, place: usize, ban: Ban) {
        self.collection.ban_of(self.address(roll, place)).set(ban);
    }

    fn recruit_again(&self) {
        self.collection.recruiting.fire();
    }
}

pub struct Shelter(pub Rc<Collection>);

impl Refuge for Shelter {
    type Host = Voice;
    type Database = NativeDatabase;

    fn host(&self) -> &Voice {
        &self.0.voice
    }

    fn database(&self) -> NativeDatabase {
        self.0.mover.database().0.clone()
    }

    fn versions_per_second(&self) -> f64 {
        self.0.settings.versions_per_second
    }

    fn sheltered_zone(&self) -> Option<Bytes> {
        self.0.shelter.get()
    }

    fn shelter(&self, zone: &[u8]) {
        self.0.shelter.set(Some(Bytes::copy_from_slice(zone)));
    }

    fn end_shelter(&self) {
        self.0.shelter.set(None);
    }
}

pub struct Alarm(pub Rc<Collection>);

impl Siren for Alarm {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.0.voice
    }

    fn patience(&self) -> f64 {
        self.0.settings.delays.none_healthy
    }

    fn lacks_healthy_teams(&self) -> Answer {
        self.0.none_healthy.get()
    }

    fn changed(&self) -> Operation<()> {
        self.0.none_healthy.next_change().boxed_local()
    }

    fn build(&self) -> Operation<()> {
        self.0.want_teams();
        self.0.check_teams()
    }
}

pub struct Record {
    collection: Rc<Collection>,
    datacenter: Option<Bytes>,
    measured: Vec<Promised<()>>,
}

impl Record {
    pub fn new(collection: &Rc<Collection>) -> Self {
        let residents = collection.residents.borrow();
        let measured = residents
            .values()
            .map(|resident| resident.measured.promised());
        Self {
            datacenter: collection.included.first().cloned().flatten(),
            measured: measured.collect(),
            collection: collection.clone(),
        }
    }
}

impl Registrar for Record {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn primary(&self) -> Answer {
        self.collection.primary()
    }

    fn datacenter(&self) -> Option<Bytes> {
        self.datacenter.clone()
    }

    fn replicas(&self) -> i32 {
        self.collection.charter.team_size as i32
    }

    fn prepared(&self) -> Operation<()> {
        let settling = self.collection.settling.clone().into_future();
        let measured = try_join_all(self.measured.clone());
        async move { try_join(settling, measured).await.map(drop) }.boxed_local()
    }

    fn calm(&self) -> Operation<()> {
        calm(self.collection.clone()).boxed_local()
    }

    fn update(&self, replicas: i32) -> Operation<i32> {
        let mover = self.collection.mover.clone();
        claim_replicas(mover, self.datacenter.clone(), replicas).boxed_local()
    }
}

pub struct Register {
    collection: Rc<Collection>,
    fetched: Rc<RefCell<Vec<Tenant>>>,
    version: Rc<Cell<Version>>,
}

impl Register {
    pub fn new(collection: &Rc<Collection>) -> Self {
        Self {
            collection: collection.clone(),
            fetched: Rc::default(),
            version: Rc::new(Cell::new(Version::NONE)),
        }
    }

    fn tenant(&self, place: usize) -> Tenant {
        self.fetched.borrow()[place].clone()
    }

    fn stranger(&self, tenant: &Tenant) -> Acquaintance {
        let recruits = self.collection.recruits.borrow();
        match recruits.contains(&server_id(tenant.store.interface.id)) {
            true => Acquaintance::Recruiting,
            false => Acquaintance::Unknown,
        }
    }

    fn resident(&self, tenant: &Tenant) -> Option<Rc<Resident>> {
        self.collection.find(server_id(tenant.store.interface.id))
    }
}

impl Directory for Register {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn interval(&self) -> f64 {
        self.collection.settings.delays.server_list
    }

    fn fetch(&self) -> Operation<()> {
        let mover = self.collection.mover.clone();
        let stock = NativeStock::new(mover.depot().network(), &mover.database().0);
        let (fetched, version) = (self.fetched.clone(), self.version.clone());
        async move {
            version.set(take_roster(mover, stock.clone()).await?);
            fetched.replace(stock.shelves().everyone());
            Ok(())
        }
        .boxed_local()
    }

    fn removed(&self) -> Operation<()> {
        self.collection.removals.next().boxed_local()
    }

    fn servers(&self) -> usize {
        self.fetched.borrow().len()
    }

    fn acquaintance(&self, place: usize) -> Acquaintance {
        let tenant = self.tenant(place);
        match (self.collection.houses(&tenant), self.resident(&tenant)) {
            (false, _) => Acquaintance::Foreign,
            (true, None) => self.stranger(&tenant),
            (true, Some(resident)) => {
                let last = resident.tenant();
                let endpoints =
                    [&tenant, &last].map(|tenant| tenant.store.interface.get_value.endpoint.token);
                match endpoints[0] == endpoints[1] && tenant.class.kind == last.class.kind {
                    true => Acquaintance::Unchanged,
                    false => Acquaintance::Changed,
                }
            }
        }
    }

    fn announce_change(&self, place: usize) {
        let tenant = self.tenant(place);
        let resident = self.resident(&tenant);
        resident
            .into_iter()
            .for_each(|resident| resident.announce(tenant.clone()));
    }

    fn admit(&self, place: usize) {
        self.collection
            .admit(self.tenant(place), self.version.get());
    }

    fn close(&self) {
        self.fetched.take();
    }
}

pub async fn any_of(
    states: Vec<Rc<Watched<Answer>>>,
    sum: Rc<Watched<Answer>>,
) -> Result<(), Fault> {
    loop {
        let holds = states.iter().any(|state| state.get() == Answer::Yes);
        sum.set(Answer::from(holds));
        let changes = states.iter().map(|state| state.next_change());
        select_all(changes).await.0?;
    }
}
