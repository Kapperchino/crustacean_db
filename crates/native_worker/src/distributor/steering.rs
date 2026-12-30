use std::{cell::RefCell, collections::BTreeSet, rc::Rc};

use crustacean_core::version::Version;
use crustacean_management::{
    exclusion::Exclusion,
    staff::{Worker, all_workers},
};
use crustacean_native_database::{listing::Process, office::NativeOffice};
use crustacean_runtime::{eventual::Eventual, host::Operation};
use crustacean_shard_movement::mover::Mover;
use crustacean_shard_teams::{
    bulletins::{follow_directory, keep_gate, keep_teams_healthy, update_replicas, watch_zone},
    enlisting::{keep_posted, recruit},
    locality::Locality,
    roster::ServerId,
    steering::{
        Freight, Helm, Inspector, Placement, Rank, Residence, Settlement, Watch,
        inspect_localities, mend_replication, settle,
    },
    thinning::Kind,
    tracker::Answer,
    wiggle::follow_speed,
};
use futures::FutureExt;

use super::{
    collection::{Collection, Origin, server_id_of},
    desk::serve,
    enlisting::{Bulletin, Exchange},
    gates::{Alarm, Barrier, Record, Register, Shelter},
    replication::Wall,
    resident::server_id,
    stock::Tenant,
    thinning::thin,
    wiggling::Keeper,
};
use crate::voice::Voice;

pub struct Heritage {
    pub tenants: Vec<Tenant>,
    pub teams: Vec<Vec<crustacean_shard_movement::identity::Id>>,
}

struct Arrivals {
    collection: Rc<Collection>,
    heritage: Rc<Heritage>,
}

fn locality_of(tenant: &Tenant) -> Locality {
    let entries = tenant.store.interface.locality.entries.iter();
    entries
        .map(|entry| (entry.key.clone(), entry.value.clone()))
        .collect()
}

impl Settlement for Arrivals {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn servers(&self) -> usize {
        self.heritage.tenants.len()
    }

    fn residence(&self, place: usize) -> Residence {
        let tenant = &self.heritage.tenants[place];
        let is_placed = self.collection.charter.places(&locality_of(tenant));
        match (self.collection.houses(tenant), is_placed) {
            (false, _) => Residence::Foreign,
            (true, true) => Residence::Sound,
            (true, false) => Residence::Unplaced,
        }
    }

    fn server(&self, place: usize) -> ServerId {
        server_id(self.heritage.tenants[place].store.interface.id)
    }

    fn locality(&self, place: usize) -> String {
        let interface = &self.heritage.tenants[place].store.interface;
        crustacean_native_database::listing::server_locality(interface)
    }

    fn suspect(&self, place: usize) {
        let store = &self.heritage.tenants[place].store;
        let address = store.place(&store.interface.get_value).contact.primary;
        let mut misplaced = self.collection.misplaced.borrow_mut();
        misplaced.insert(Exclusion::of(&address));
    }

    fn is_inspected(&self) -> Answer {
        Answer::from(!self.collection.inspecting.borrow().is_settled())
    }

    fn inspect(&self) {
        let inspection = Inspection {
            collection: self.collection.clone(),
            workers: Rc::default(),
        };
        let inspecting = Eventual::launch(inspect_localities(inspection));
        self.collection.inspecting.replace(inspecting.clone());
        self.collection.crew.add(inspecting.into_future());
    }

    fn admit(&self, place: usize) {
        let tenant = self.heritage.tenants[place].clone();
        self.collection.admit(tenant, Version(0));
    }

    fn teams(&self) -> usize {
        self.heritage.teams.len()
    }

    fn add_team(&self, place: usize) {
        let members = self.heritage.teams[place].iter().copied();
        let members: Vec<ServerId> = members.map(server_id_of).collect();
        self.collection.add_team(&members, Origin::Recorded);
    }
}

struct Inspection {
    collection: Rc<Collection>,
    workers: Rc<RefCell<Vec<Process>>>,
}

impl Inspection {
    fn exclusion(&self, worker: usize) -> Exclusion {
        Exclusion::of(&self.workers.borrow()[worker].address())
    }

    fn is_placed(&self, worker: usize) -> bool {
        let workers = self.workers.borrow();
        let mut needed = self.collection.charter.policy.attributes().into_iter();
        needed.all(|name| workers[worker].attribute(&name).is_some())
    }
}

impl Inspector for Inspection {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn delay(&self) -> f64 {
        self.collection.settings.delays.absence
    }

    fn survey(&self) -> Operation<()> {
        let database = self.collection.mover.database().0.clone();
        let workers = self.workers.clone();
        async move {
            let found = all_workers(NativeOffice::new(&database), database).await?;
            workers.replace(found);
            Ok(())
        }
        .boxed_local()
    }

    fn workers(&self) -> usize {
        self.workers.borrow().len()
    }

    fn address(&self, worker: usize) -> String {
        self.exclusion(worker).to_string()
    }

    fn placement(&self, worker: usize) -> Placement {
        let misplaced = self.collection.misplaced.borrow();
        let is_suspected = misplaced.contains(&self.exclusion(worker));
        match (is_suspected, self.is_placed(worker)) {
            (false, _) => Placement::Unsuspected,
            (true, true) => Placement::Corrected,
            (true, false) => Placement::Misplaced,
        }
    }

    fn pardon(&self, worker: usize) {
        let address = self.exclusion(worker);
        self.collection.misplaced.borrow_mut().remove(&address);
    }

    fn suspects(&self) -> usize {
        self.collection.misplaced.borrow().len()
    }

    fn suspect(&self, place: usize) -> String {
        let misplaced = self.collection.misplaced.borrow();
        misplaced
            .iter()
            .nth(place)
            .map(Exclusion::to_string)
            .unwrap_or_default()
    }

    fn forget(&self, place: usize) {
        let mut misplaced = self.collection.misplaced.borrow_mut();
        let kept: BTreeSet<Exclusion> = misplaced
            .iter()
            .enumerate()
            .filter(|(position, _)| *position != place)
            .map(|(_, address)| *address)
            .collect();
        *misplaced = kept;
    }

    fn explain(&self, fault: crustacean_runtime::fault::Fault) -> String {
        format!("{:?}", fault.code)
    }

    fn recruit_again(&self) {
        self.collection.recruiting.fire();
    }
}

pub struct Rudder {
    pub collection: Rc<Collection>,
    pub heritage: RefCell<Option<Rc<Heritage>>>,
    pub leaving: Rc<RefCell<Option<ServerId>>>,
    leaving_twin: Rc<RefCell<Option<ServerId>>>,
}

impl Rudder {
    pub fn new(collection: &Rc<Collection>, heritage: Heritage) -> Self {
        Self {
            collection: collection.clone(),
            heritage: RefCell::new(Some(Rc::new(heritage))),
            leaving: Rc::default(),
            leaving_twin: Rc::default(),
        }
    }
}

impl Helm for Rudder {
    type Host = Voice;

    fn host(&self) -> &Voice {
        &self.collection.voice
    }

    fn settled(&self) -> Operation<()> {
        let heritage = self.heritage.borrow().clone();
        let collection = self.collection.clone();
        async move {
            let heritage = heritage.expect("a collection settles once");
            settle(Arrivals {
                collection,
                heritage,
            })
            .await
        }
        .boxed_local()
    }

    fn forget_origin(&self) {
        self.heritage.take();
    }

    fn primary(&self) -> Answer {
        self.collection.primary()
    }

    fn failure(&self) -> Operation<()> {
        self.collection.crew.failure().boxed_local()
    }

    fn tracking_failure(&self) -> Operation<()> {
        self.collection.tracking.promised().boxed_local()
    }

    fn ready(&self) -> Operation<()> {
        self.collection.ready.clone().boxed_local()
    }

    fn is_due(&self, watch: Watch) -> Answer {
        match watch {
            Watch::DiscardedTeams => Answer::from(self.collection.discarding.borrow().is_settled()),
            Watch::ReplicaCount => Answer::from(!self.collection.included.is_empty()),
            Watch::WrongStores => Answer::from(self.collection.retiring.borrow().is_settled()),
            Watch::SpareMachineTeams
            | Watch::SpareServerTeams
            | Watch::ServerList
            | Watch::HealthyTeams
            | Watch::Exclusions
            | Watch::Maintenance
            | Watch::Requests
            | Watch::Recruiter
            | Watch::Recruitment
            | Watch::Replication
            | Watch::Wiggle => Answer::Yes,
        }
    }

    fn begin(&self, watch: Watch) {
        let collection = &self.collection;
        let crew = &collection.crew;
        match watch {
            Watch::DiscardedTeams => collection.clear_misfits(),
            Watch::SpareMachineTeams => crew.add(thin(collection.clone(), Kind::Machines)),
            Watch::SpareServerTeams => crew.add(thin(collection.clone(), Kind::Servers)),
            Watch::ReplicaCount => crew.add(update_replicas(Record::new(collection))),
            Watch::ServerList => crew.add(follow_directory(Register::new(collection))),
            Watch::HealthyTeams => crew.add(keep_teams_healthy(Alarm(collection.clone()))),
            Watch::Exclusions => crew.add(keep_gate(Barrier::new(collection))),
            Watch::Maintenance => crew.add(watch_zone(Shelter(collection.clone()))),
            Watch::Requests => crew.add(serve(collection.clone())),
            Watch::Recruiter => crew.add(recruit(Exchange(collection.clone()))),
            Watch::Recruitment => crew.add(keep_posted(Bulletin(collection.clone()))),
            Watch::Replication => crew.add(mend_replication(Wall::new(collection))),
            Watch::WrongStores => collection.clear_wrong_stores(),
            Watch::Wiggle => crew.add(follow_speed(Keeper::new(collection))),
        }
    }

    fn report_teams(&self) {
        self.collection.report_teams();
    }

    fn removed_server(&self) -> Operation<()> {
        let (collection, leaving) = (self.collection.clone(), self.leaving.clone());
        async move {
            let removed = collection.removed.next().await?;
            leaving.replace(Some(removed));
            Ok(())
        }
        .boxed_local()
    }

    fn remove_server(&self) {
        let leaving = self.leaving.take();
        leaving
            .into_iter()
            .for_each(|server| self.collection.remove_server(server));
    }

    fn removed_twin(&self) -> Operation<()> {
        let (collection, leaving) = (self.collection.clone(), self.leaving_twin.clone());
        async move {
            let removed = collection.removed_twins.next().await?;
            leaving.replace(Some(removed));
            Ok(())
        }
        .boxed_local()
    }

    fn remove_twin(&self) {
        let leaving = self.leaving_twin.take();
        leaving
            .into_iter()
            .for_each(|twin| self.collection.remove_twin(twin));
    }

    fn announce_removal(&self) {
        self.collection.removals.fire();
    }

    fn recruit_again(&self) {
        self.collection.recruiting.fire();
    }

    fn health_changed(&self) -> Operation<()> {
        self.collection.none_healthy.next_change().boxed_local()
    }

    fn lacks_healthy_teams(&self) -> Answer {
        self.collection.none_healthy.get()
    }

    fn freight(&self) -> Freight {
        let residents = self.collection.residents.borrow();
        let standing = residents.values().filter(|resident| {
            let health = resident.health.get();
            health.is_some_and(|health| health.failed == Answer::No)
        });
        Freight {
            bytes: residents
                .values()
                .map(|resident| resident.figures().data_in_flight)
                .sum(),
            unhealthy_servers: self.collection.unhealthy.get(),
            servers: residents.len(),
            standing_servers: standing.count(),
            teams: self.collection.squads.borrow().len(),
            team_size: self.collection.charter.team_size as i32,
            lacks_optimal_teams: self.collection.none_optimal.get(),
        }
    }

    fn ranks(&self) -> Vec<Rank> {
        let ranks = self.collection.ranks.borrow();
        let ranks = ranks.iter();
        ranks
            .map(|(priority, teams)| Rank {
                priority: *priority,
                teams: *teams,
            })
            .collect()
    }

    fn log_interval(&self) -> f64 {
        self.collection.settings.delays.logging
    }
}
