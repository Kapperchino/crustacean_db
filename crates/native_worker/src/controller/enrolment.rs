use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_cluster_controller::{
    class::{ProcessClass, Role},
    enlistment::Assignment,
    enrolment::{
        Allegiance, Application, ClusterId, DatabaseInfo, EnrolmentDesk, Greeting, Purpose,
    },
    registration::{Arrival, ClassChoice, ClassDirectory, Generation, Record},
    singletons::Office,
    worker::WorkerId,
};
use crustacean_configuration::newsroom::Role as Subject;
use crustacean_core::{address::Address, error::ErrorCode};
use crustacean_native_network::{
    cluster::Coordinator,
    seat::addresses,
    service::{Asked, Caller},
    socket::wire::contact,
};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    host::{Host, Operation},
};
use crustacean_wire::{
    domain::Flag,
    interface::worker::{
        PriorityInfo, ProcessClass as WireClass, RegisterWorkerReply, RegisterWorkerRequest,
        WorkerDetails,
    },
    uid::Uid,
};
use futures::FutureExt;

use super::{
    attendance::watch,
    banishment::Banishment,
    cabinet::{chairs::chair, seats::Switch},
    court::{Court, Enrolled, Process, Supplies, attribute, printed},
    newsroom::{Subscriber, subscription},
};
use crate::class::Class;

const WRONG_CLUSTER: ErrorCode = ErrorCode::INVALID_CLUSTER_ID;

pub struct Applicant {
    court: Rc<Court>,
    request: RegisterWorkerRequest,
    caller: RefCell<Option<Caller<RegisterWorkerReply>>>,
    class: RefCell<WireClass>,
    priority: RefCell<PriorityInfo>,
    coordinators: Rc<RefCell<Vec<Address>>>,
}

fn record(id: Uid, generation: i64) -> Record {
    Record {
        worker: WorkerId([id.first, id.second]),
        generation: Generation(generation),
    }
}

impl Applicant {
    pub fn new(court: Rc<Court>, asked: Asked<RegisterWorkerRequest>) -> Self {
        let Asked { request, caller } = asked;
        Self {
            court,
            class: RefCell::new(request.class.clone()),
            priority: RefCell::new(request.priority.clone()),
            request,
            caller: RefCell::new(Some(caller)),
            coordinators: Rc::default(),
        }
    }

    fn process(&self) -> Process {
        attribute(&self.request.worker.locality, b"processid")
    }

    fn id(&self) -> Uid {
        self.request.worker.log.endpoint.token
    }

    fn listed(&self) -> Option<Assignment> {
        let classes = self.court.classes.borrow();
        classes.get(&self.process()?).copied()
    }

    fn known(&self) -> Option<Record> {
        let roll = self.court.roll.borrow();
        let enrolled = roll.get(&self.process())?;
        let id = enrolled.details.worker.log.endpoint.token;
        Some(record(id, enrolled.generation))
    }

    fn watcher(&self) -> Eventual<()> {
        watch(
            &self.court,
            self.process(),
            self.request.worker.clone(),
            self.class.borrow().clone(),
        )
    }

    fn is_coordinator(&self) -> bool {
        let contact = contact(self.request.worker.log.endpoint.addresses.clone());
        self.coordinators.borrow().contains(&contact.primary)
    }

    fn details(&self) -> WorkerDetails {
        WorkerDetails {
            worker: self.request.worker.clone(),
            class: self.class.borrow().clone(),
            degraded: self.request.degraded,
            recovered_disk_files: self.request.recovered_disk_files,
        }
    }

    fn change(&self, change: impl FnOnce(&mut Enrolled)) {
        let mut roll = self.court.roll.borrow_mut();
        roll.get_mut(&self.process())
            .map(change)
            .unwrap_or_default();
    }

    fn described(&self, event: Event) -> Event {
        let locality = &self.request.worker.locality;
        event
            .about(self.court.about())
            .detail(c"WorkerId", self.id().abbreviated())
            .detail(c"ProcessId", printed(self.process()))
            .detail(c"ZoneId", printed(attribute(locality, b"zoneid")))
            .detail(c"DataHall", printed(attribute(locality, b"data_hall")))
            .detail(c"PClass", Class::coded(self.request.class.class).name())
            .detail(c"Workers", self.court.roll.borrow().len())
    }
}

impl EnrolmentDesk for Applicant {
    fn find_coordinators(&self) -> Operation<()> {
        let (host, found) = (self.court.host().clone(), self.coordinators.clone());
        let places = self.court.cluster.coordinators();
        async move {
            for place in places {
                let known = match place {
                    Coordinator::Address(address) => vec![address],
                    Coordinator::Name(name) => addresses(&host, &name).await.unwrap_or_default(),
                };
                found.borrow_mut().extend(known);
            }
            Ok(())
        }
        .boxed_local()
    }

    fn allegiance(&self) -> Allegiance {
        let known = |id: Option<Uid>| id.map(|id| ClusterId([id.first, id.second]));
        Allegiance {
            worker: known(self.request.cluster),
            cluster: known(self.court.household.cluster_id.get()),
            purpose: match Class::coded(self.request.class.class) {
                Class::Tester => Purpose::Testing,
                _ => Purpose::Service,
            },
        }
    }

    fn refuse(&self) {
        let own = self.court.household.cluster_id.get().unwrap_or_default();
        let refused = Event::error(c"WorkerBelongsToExistingCluster")
            .about(self.court.about())
            .detail(
                c"WorkerClusterId",
                self.request.cluster.unwrap_or_default().to_string(),
            )
            .detail(c"ClusterControllerClusterId", own.to_string())
            .detail(c"WorkerId", self.id().abbreviated())
            .detail(c"ProcessId", printed(self.process()));
        self.court.host().report(refused);
        let caller = self.caller.take();
        caller
            .into_iter()
            .for_each(|caller| caller.answer(Err(WRONG_CLUSTER)));
    }

    fn application(&self) -> Application {
        Application {
            record: record(self.id(), self.request.generation),
            known: self.known(),
        }
    }

    fn note_incompatible_peers(&self) {
        let reader = &self.request.worker.database_info.endpoint;
        self.court.readers.borrow_mut().come_back(reader);
    }

    fn greet(&self, greeting: Greeting) {
        let recovered = i64::from(self.request.recovered_disk_files == Flag::On);
        let greeted = match greeting {
            Greeting::Welcome => self.described(Event::info(c"ClusterControllerActualWorkers")),
            Greeting::Again => self
                .described(Event::info(c"ClusterControllerWorkerAlreadyRegistered"))
                .once_per_second()
                .detail(c"Degraded", i64::from(self.request.degraded == Flag::On)),
        };
        let greeted = greeted.detail(c"RecoveredDiskFiles", recovered);
        self.court.host().report(greeted);
    }

    fn await_better_recruits(&self) {
        self.court.expect_better_recruits();
    }

    fn appraise(&self) {
        let Application { record, known } = self.application();
        let initial = ProcessClass::from(i32::from(self.request.initial_class.class));
        let listed = self.listed();
        let directory = match (self.court.supplies.get(), listed) {
            (Supplies::Unknown, _) => ClassDirectory::Unread,
            (Supplies::Known, None) => ClassDirectory::Unlisted,
            (Supplies::Known, Some(listed)) => ClassDirectory::Listed(listed.source()),
        };
        let class = match (
            directory.choice(record.acquaintance(known), initial),
            listed,
        ) {
            (ClassChoice::Listed, Some(listed)) => WireClass {
                class: listed.class,
                source: listed.source,
            },
            (ClassChoice::Requested | ClassChoice::Listed, _) => self.request.class.clone(),
            (ClassChoice::Initial, _) => self.request.initial_class.clone(),
        };
        let fitness = ProcessClass::from(i32::from(class.class)).fitness(Role::ClusterController);
        self.priority.borrow_mut().class_fitness = fitness as u8;
        self.class.replace(class);
    }

    fn note_exclusion(&self) {
        if self.court.settled_plan.get() {
            let plan = self.court.plan.borrow();
            let banned = Banishment::declared(self.court.host(), &plan);
            let worker = &self.request.worker;
            let contact = self.court.host().place(&worker.log).contact;
            let is_banned = banned.names_worker(&contact, &worker.locality);
            self.priority.borrow_mut().is_excluded = is_banned.into();
        }
    }

    fn enter(&self) {
        let enrolled = Enrolled {
            details: self.details(),
            initial_class: self.request.initial_class.clone(),
            priority: self.priority.borrow().clone(),
            generation: self.request.generation,
            issues: self.request.issues.clone(),
            reboots: 0,
            caller: self.caller.take(),
            watcher: self.watcher(),
        };
        self.court
            .roll
            .borrow_mut()
            .insert(self.process(), enrolled);
        self.court.recall_master(&self.process());
    }

    fn renew(&self) {
        let (caller, details) = (self.caller.take(), self.details());
        self.change(|enrolled| {
            let former = std::mem::replace(&mut enrolled.caller, caller);
            former.into_iter().for_each(Caller::withhold);
            enrolled.details = WorkerDetails {
                worker: enrolled.details.worker.clone(),
                ..details
            };
            enrolled.priority = self.priority.borrow().clone();
            enrolled.initial_class = self.request.initial_class.clone();
            enrolled.generation = self.request.generation;
            enrolled.issues = self.request.issues.clone();
        });
    }

    fn replace_interface(&self) {
        let watcher = self.watcher();
        let gone = Cell::new(None);
        self.change(|enrolled| {
            let former =
                std::mem::replace(&mut enrolled.details.worker, self.request.worker.clone());
            gone.set(Some(former.database_info.endpoint));
            std::mem::replace(&mut enrolled.watcher, watcher).cancel();
        });
        let gone = gone.take().into_iter();
        gone.for_each(|gone| self.court.readers.borrow_mut().leave(gone));
    }

    fn follow_knobs(&self) {
        let request = &self.request;
        let seen = request.last_seen_knobs.zip(request.knob_classes.clone());
        let watcher = self.court.roll.borrow();
        let watcher = watcher.get(&self.process());
        let watcher = watcher.map(|enrolled| enrolled.watcher.clone());
        let knobs = self.court.knobs.borrow();
        let known = seen.zip(watcher).zip(knobs.as_ref()).into_iter();
        known.for_each(|(((seen, classes), watcher), knobs)| {
            let subscriber = Subscriber {
                network: self.court.household.network.clone(),
                worker: request.broadcasts.clone(),
                watcher,
            };
            let role = match self.is_coordinator() {
                true => Subject::Coordinator,
                false => Subject::Worker,
            };
            let details = subscription(&request.broadcasts, classes.classes, seen, role);
            self.court.crew.add(knobs.register(subscriber, details));
        });
    }

    fn database_info(&self) -> DatabaseInfo {
        match self.request.wants_database_info {
            Flag::On => DatabaseInfo::Wanted,
            Flag::Off => DatabaseInfo::Held,
        }
    }

    fn publish_database_info(&self) {
        let reader = self.request.worker.database_info.endpoint.clone();
        self.court.readers.borrow_mut().want(reader);
        self.court.subscription.fire();
    }

    fn review_requests(&self) {
        self.court.review();
    }

    fn arrival(&self, office: Office) -> Option<Arrival> {
        let court = &self.court;
        let mode = court.plan.borrow().configuration().numbers.encryption_mode;
        let is_served = match office {
            Office::Ratekeeper | Office::DataDistributor | Office::ConsistencyScan => true,
            Office::BlobManager => court.granules.get() == Switch::On,
            Office::BlobMigrator => court.restoring.get() == Switch::On,
            Office::EncryptKeyProxy => mode > 0,
        };
        is_served
            .then(|| chair(office).arrival(court, &self.request))
            .flatten()
    }

    fn turn_away(&self, office: Office) {
        chair(office).turn_away(&self.court, &self.request);
    }

    fn announce(&self, office: Office) {
        chair(office).announce(&self.court, &self.request);
    }

    fn dismiss_incumbent(&self, office: Office) {
        chair(office).dismiss_holder(&self.court, &self.request);
    }

    fn seat(&self, office: Office) {
        chair(office).seat(&self.court, &self.request);
    }

    fn tell_appraisal(&self) {
        let priority = self.priority.borrow().clone();
        if priority != self.request.priority {
            let class = self.class.borrow().clone();
            let reply = RegisterWorkerReply { class, priority };
            self.change(|enrolled| {
                let caller = enrolled.caller.take();
                caller
                    .map(|caller| caller.answer(Ok(reply)))
                    .unwrap_or_default();
            });
        }
    }
}

pub fn address(details: &WorkerDetails) -> String {
    contact(details.worker.log.endpoint.addresses.clone())
        .primary
        .to_string()
}
