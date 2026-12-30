use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_cluster_controller::{
    enlistment::Assignment, pacing::Interlude, reign::Tenure, scene::Patience,
};
use crustacean_core::address::Contact;
use crustacean_knobs::table;
use crustacean_native_coordinator::presence::stream;
use crustacean_native_database::{blueprint::Plan, database::NativeDatabase};
use crustacean_native_network::{cluster::Cluster, service::Caller, station::Native};
use crustacean_runtime::{
    crew::Crew,
    eventual::Eventual,
    fault::Fault,
    host::Host,
    promise::Promise,
    trigger::{Trigger, Watched},
};
use crustacean_transport::station::Station;
use crustacean_wire::{
    address::Endpoint,
    domain::Flag,
    interface::{
        common::LocalityData,
        coordination::{ClientDbInfo, TenantMode},
        database_info::{RecoveryState, ServerDbInfo},
        log_system::{LogSystemConfig, LogSystemKind},
        master::{LifetimeToken, MasterInterface},
        recruitment::{
            RecruitBlobWorkerReply, RecruitBlobWorkerRequest, RecruitStorageReply,
            RecruitStorageRequest,
        },
        settings::{EncryptionKind, EncryptionMode},
        worker::{
            ControllerInterface, PriorityInfo, ProcessClass, RegisterWorkerReply, WorkerDetails,
        },
    },
    uid::Uid,
};

use super::{
    banishment::Banishment,
    cabinet::seats::{Seats, Switch},
    hosting::Petition,
    newsroom::KnobPress,
    reviewing::review,
    roster::Roster,
    survey::{stock::Stocked, visitors::Visitors},
    switchboard::Inboxes,
};
use crate::{
    household::{Household, News},
    suitability::ControllerTrial,
    voice::Voice,
};

pub type Process = Option<Bytes>;

pub struct Enrolled {
    pub details: WorkerDetails,
    pub initial_class: ProcessClass,
    pub priority: PriorityInfo,
    pub generation: i64,
    pub issues: Vec<Bytes>,
    pub reboots: i32,
    pub caller: Option<Caller<RegisterWorkerReply>>,
    pub watcher: Eventual<()>,
}

impl Enrolled {
    pub fn tell_appraisal(&mut self) {
        let reply = RegisterWorkerReply {
            class: self.details.class.clone(),
            priority: self.priority.clone(),
        };
        let caller = self.caller.take().into_iter();
        caller.for_each(|caller| caller.answer(Ok(reply.clone())));
    }
}

#[derive(Clone, Debug)]
pub struct ClientNews(pub Rc<ClientDbInfo>);

impl PartialEq for ClientNews {
    fn eq(&self, Self(other): &Self) -> bool {
        self.0.id == other.id
    }
}

#[derive(Default)]
pub struct Readers {
    pub wanting: Vec<Endpoint>,
    pub gone: Vec<Endpoint>,
}

impl Readers {
    pub fn want(&mut self, reader: Endpoint) {
        if !self.wanting.contains(&reader) {
            self.wanting.push(reader);
        }
    }

    pub fn leave(&mut self, reader: Endpoint) {
        self.gone.push(reader);
    }

    pub fn come_back(&mut self, reader: &Endpoint) {
        self.gone.retain(|gone| gone != reader);
    }

    pub fn take(&mut self) -> Vec<Endpoint> {
        let gone = std::mem::take(&mut self.gone);
        let mut wanting = std::mem::take(&mut self.wanting);
        wanting.retain(|reader| !gone.contains(reader));
        wanting
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Supplies {
    Unknown,
    Known,
}

#[derive(Default)]
pub struct Waiting {
    pub storage: Vec<Petition<RecruitStorageRequest>>,
    pub blob_workers: Vec<Petition<RecruitBlobWorkerRequest>>,
    pub granted_storage: Option<RecruitStorageReply>,
    pub granted_blob_worker: Option<RecruitBlobWorkerReply>,
}

pub struct Court {
    pub household: Rc<Household>,
    pub id: Uid,
    pub inboxes: Rc<Inboxes>,
    pub roll: RefCell<BTreeMap<Process, Enrolled>>,
    pub news: Watched<News>,
    pub client_news: Watched<ClientNews>,
    pub readers: RefCell<Readers>,
    pub subscription: Trigger,
    pub waiting: RefCell<Waiting>,
    pub crew: Crew,
    pub step: Cell<i64>,
    pub began: f64,
    pub master: RefCell<Process>,
    pub bereaved: RefCell<Process>,
    pub plan: RefCell<Plan>,
    pub registrations: Cell<i64>,
    pub stalled: Cell<Flag>,
    pub tenure: Cell<Tenure>,
    pub settled_plan: Cell<bool>,
    pub reviewing: Trigger,
    pub knobs: RefCell<Option<KnobPress>>,
    pub cluster: Cluster,
    pub database: NativeDatabase,
    pub stock: RefCell<Vec<Stocked>>,
    pub visitors: RefCell<Visitors>,
    pub seats: Seats,
    pub roster: Roster,
    pub last_recruitment: Cell<f64>,
    pub granules: Watched<Switch>,
    pub restoring: Watched<Switch>,
    pub encryption: Promise<EncryptionMode>,
    pub supplies: Cell<Supplies>,
    pub classes: RefCell<BTreeMap<Bytes, Assignment>>,
    pub deposing: Trigger,
    checker: RefCell<Option<Eventual<()>>>,
    settled_at: Cell<Option<f64>>,
}

pub fn attribute(locality: &LocalityData, name: &[u8]) -> Option<Bytes> {
    let entry = locality.entries.iter().find(|entry| entry.key == name)?;
    entry.value.clone()
}

pub fn printed(text: Option<Bytes>) -> String {
    text.map_or("[not set]".to_owned(), |text| {
        String::from_utf8_lossy(&text).into_owned()
    })
}

fn no_clients() -> ClientDbInfo {
    ClientDbInfo {
        grv_proxies: Vec::new(),
        commit_proxies: Vec::new(),
        id: Uid::default(),
        forward: None,
        history: Vec::new(),
        tenant_mode: TenantMode { mode: 0 },
        encrypt_key_proxy: None,
        cluster_id: Uid::default(),
        cluster_type: 0,
        metacluster_name: None,
    }
}

pub fn no_logs() -> LogSystemConfig {
    LogSystemConfig {
        kind: LogSystemKind::Empty,
        log_sets: Vec::new(),
        log_router_tags: 0,
        old_logs: Vec::new(),
        expected_log_sets: 0,
        recruitment: Uid::default(),
        stopped: Flag::Off,
        recovered_at: None,
        pseudo_localities: Vec::new(),
        transaction_state_tags: 0,
        epoch: 0,
        oldest_backup_epoch: 0,
    }
}

fn first_news(controller: ControllerInterface, own: Contact, id: Uid) -> ServerDbInfo {
    ServerDbInfo {
        id,
        master_lifetime: LifetimeToken {
            cluster_controller: controller.client.open_database.endpoint.token,
            count: 0,
        },
        controller,
        client: no_clients(),
        distributor: None,
        master: MasterInterface {
            locality: LocalityData {
                entries: Vec::new(),
            },
            wait_failure: stream(own)(Uid::default()),
        },
        ratekeeper: None,
        blob_manager: None,
        blob_migrator: None,
        consistency_scan: None,
        resolvers: Vec::new(),
        recovery_count: 0,
        recovery_state: RecoveryState::Uninitialized,
        log_system: no_logs(),
        prior_committed_logs: Vec::new(),
        latency_bands: None,
        generation: 1,
    }
}

impl Court {
    pub fn open(
        household: &Rc<Household>,
        interface: ControllerInterface,
        inboxes: Rc<Inboxes>,
        cluster: Cluster,
    ) -> Result<Rc<Self>, Fault> {
        let host = household.host();
        let database =
            NativeDatabase::open_for_server(&household.network, household.cluster_file.clone())?;
        let plan = Plan::stored(host, &database.tuning().usual_roles, &[])?;
        let id = interface.client.open_database.endpoint.token;
        let news = first_news(interface, host.contact(), host.random_id());
        Ok(Rc::new(Self {
            household: household.clone(),
            id,
            inboxes,
            roll: RefCell::default(),
            news: Watched::new(News(Rc::new(news))),
            client_news: Watched::new(ClientNews(Rc::new(no_clients()))),
            readers: RefCell::default(),
            subscription: Trigger::default(),
            waiting: RefCell::default(),
            crew: Crew::default(),
            step: Cell::default(),
            began: host.now(),
            master: RefCell::default(),
            bereaved: RefCell::default(),
            plan: RefCell::new(plan),
            registrations: Cell::default(),
            stalled: Cell::new(Flag::Off),
            tenure: Cell::new(Tenure::Continuing),
            settled_plan: Cell::new(false),
            reviewing: Trigger::default(),
            knobs: RefCell::default(),
            cluster,
            database,
            stock: RefCell::default(),
            visitors: RefCell::default(),
            seats: Seats::default(),
            roster: Roster::default(),
            last_recruitment: Cell::default(),
            granules: Watched::new(Switch::Off),
            restoring: Watched::new(Switch::Off),
            encryption: Promise::default(),
            supplies: Cell::new(Supplies::Unknown),
            classes: RefCell::default(),
            deposing: Trigger::default(),
            checker: RefCell::default(),
            settled_at: Cell::default(),
        }))
    }

    pub fn host(&self) -> &Native {
        self.household.host()
    }

    pub fn voice(&self) -> Voice {
        Voice {
            host: self.host().clone(),
            id: self.id,
        }
    }

    pub fn about(&self) -> [u64; 2] {
        [self.id.first, self.id.second]
    }

    pub fn expect_better_recruits(&self) {
        let delay = &table::WAIT_FOR_GOOD_RECRUITMENT_DELAY;
        let settled_at = self.host().now() + self.household.knobs.get(delay);
        self.settled_at.set(Some(settled_at));
    }

    pub fn patience(&self) -> Patience {
        let now = self.host().now();
        match self.settled_at.get().is_some_and(|at| at <= now) {
            true => Patience::Exhausted,
            false => Patience::Waiting,
        }
    }

    pub fn exclude(&self, plan: &Plan) {
        let banned = Banishment::declared(self.host(), plan);
        let mut roll = self.roll.borrow_mut();
        roll.values_mut().for_each(|enrolled| {
            let worker = &enrolled.details.worker;
            let contact = self.host().place(&worker.log).contact;
            let is_banned = Flag::from(banned.names_worker(&contact, &worker.locality));
            if enrolled.priority.is_excluded != is_banned {
                enrolled.priority.is_excluded = is_banned;
                enrolled.tell_appraisal();
            }
        });
    }

    pub fn settle_encryption(&self, mode: EncryptionMode) {
        if !self.encryption.is_settled() {
            self.encryption.settle(Ok(mode));
        }
    }

    pub fn settles_in(&self) -> Option<f64> {
        let now = self.host().now();
        self.settled_at.get().map(|at| (at - now).max(0.0))
    }

    pub fn knows(&self, locality: &LocalityData) -> bool {
        let process = attribute(locality, b"processid");
        self.roll.borrow().contains_key(&process)
    }

    pub fn interlude(&self) -> Interlude {
        let knobs = &self.household.knobs;
        let seconds = knobs.get(&table::ATTEMPT_RECRUITMENT_DELAY);
        let long_laps = (seconds / knobs.get(&table::LOW_PRIORITY_MAX_DELAY)) as u32;
        let laps = knobs.get(&table::LOW_PRIORITY_DELAY_COUNT) as u32;
        Interlude {
            seconds,
            laps: long_laps.max(laps),
        }
    }

    pub fn needs_keys(&self) -> bool {
        let mode = self.encryption.promised().outcome();
        let is_encrypted = matches!(mode, Some(Ok(mode)) if mode.kind != EncryptionKind::Disabled);
        let has_service = &table::ENABLE_REST_KMS_COMMUNICATION;
        let is_wanted = is_encrypted || self.household.knobs.get(has_service);
        is_wanted && self.household.company.controller == ControllerTrial::Everything
    }

    pub fn forget_master(&self, lost: &Process) {
        self.master
            .borrow_mut()
            .take_if(|master| Some(&*master) == lost.as_ref());
    }

    pub fn recall_master(&self, arrived: &Process) {
        let news = self.news.get().0;
        let current = attribute(&news.master.locality, b"processid");
        let mut master = self.master.borrow_mut();
        let arrived = arrived.clone().filter(|_| *arrived == current);
        *master = master.take().or(arrived);
    }

    pub fn review(self: &Rc<Self>) {
        let mut checker = self.checker.borrow_mut();
        let is_idle = checker.as_ref().is_none_or(Eventual::is_settled);
        if is_idle {
            *checker = Some(Eventual::launch(review(self.clone())));
        }
    }

    pub fn publish(&self, change: impl FnOnce(&mut ServerDbInfo)) {
        let mut news = ServerDbInfo::clone(&self.news.get().0);
        change(&mut news);
        news.id = self.host().random_id();
        news.generation += 1;
        self.news.set(News(Rc::new(news)));
    }

    pub fn adjourn(&self) {
        self.crew.dismiss();
        self.knobs.take();
        let roll = self.roll.take();
        roll.values().for_each(|enrolled| enrolled.watcher.cancel());
        drop(roll);
        self.waiting.take();
        self.seats.adjourn();
        drop(self.checker.take());
        self.database.close();
    }
}
