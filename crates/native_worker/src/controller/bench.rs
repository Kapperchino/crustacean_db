use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_cluster_controller::{
    enrolment::enrol,
    headquarters::{Call, End, Headquarters, Need, Supply, Vacancy},
    news::{Knowledge, Subscription, deliver},
};
use crustacean_knobs::table;
use crustacean_native_network::{
    service::{Asked, Caller, Inbox},
    station::Native,
};
use crustacean_runtime::{
    event::{Event, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_transport::network::Manner;
use crustacean_wire::{
    domain::Flag,
    interface::{
        cluster::{ClientWorkers, ClientWorkersRequest},
        common::Void,
        coordination::{ClientDbInfo, ClientInfoRequest},
        database_info::{ServerDbInfo, ServerDbInfoRequest},
        recruitment::{RecruitBlobWorkerRequest, RecruitStorageRequest},
        worker::{
            CoordinationPing, FailureWatch, GetWorkersRequest, RegisterMasterRequest,
            RegisterWorkerRequest, Workers,
        },
    },
    reply::Request,
};
use crustacean_worker::role::{Departure, Ending, Role};
use futures::FutureExt;

use super::{
    cabinet::bureau::staff_offices,
    court::{Court, Supplies},
    enrolment::Applicant,
    hosting::{Petition, blob_host, storage_host},
    newsroom::open,
    noticeboard::hang,
    palace::dynasty,
    press::press,
    roster::keep_roster,
    survey::tidings::tell,
    switchboard::Inboxes,
};
use crate::{class::Class, employment::refresh, whereabouts::Whereabouts};

const TESTERS_ONLY: i32 = 1;
const PING_INTERVAL: f64 = 60.0;
const SERVER_PATIENCE: f64 = 300.0;

type Slot<Q> = RefCell<Option<Asked<Q>>>;

#[derive(Default)]
struct Desk {
    databases: Slot<ClientInfoRequest>,
    storage: Slot<RecruitStorageRequest>,
    blob_workers: Slot<RecruitBlobWorkerRequest>,
    registrations: Slot<RegisterWorkerRequest>,
    workers: Slot<GetWorkersRequest>,
    client_workers: Slot<ClientWorkersRequest>,
    masters: Slot<RegisterMasterRequest>,
    database_infos: Slot<ServerDbInfoRequest>,
    greetings: Slot<FailureWatch>,
}

pub struct Bench {
    court: Rc<Court>,
    desk: Rc<Desk>,
    whereabouts: Whereabouts,
    defeat: Eventual<()>,
    pinged: Cell<f64>,
    failure: Rc<Cell<Option<Fault>>>,
}

struct ClientReader {
    court: Rc<Court>,
    asked: RefCell<Option<Asked<ClientInfoRequest>>>,
}

struct ServerReader {
    court: Rc<Court>,
    asked: RefCell<Option<Asked<ServerDbInfoRequest>>>,
}

impl Subscription for ClientReader {
    type Host = Native;

    fn host(&self) -> &Native {
        self.court.host()
    }

    fn knowledge(&self) -> Knowledge {
        let known = self.asked.borrow();
        let known = known.as_ref().map(|asked| asked.request.known_client_info);
        match known == Some(self.court.client_news.get().0.id) {
            true => Knowledge::Current,
            false => Knowledge::Outdated,
        }
    }

    fn change(&self) -> Operation<()> {
        self.court.client_news.next_change().boxed_local()
    }

    fn deliver(&self) {
        let news = ClientDbInfo::clone(&self.court.client_news.get().0);
        let asked = self.asked.take().into_iter();
        asked.for_each(|asked| asked.caller.answer(Ok(news.clone())));
    }
}

impl Subscription for ServerReader {
    type Host = Native;

    fn host(&self) -> &Native {
        self.court.host()
    }

    fn knowledge(&self) -> Knowledge {
        let known = self.asked.borrow();
        let known = known.as_ref().map(|asked| asked.request.known);
        match known == Some(self.court.news.get().0.id) {
            true => Knowledge::Current,
            false => Knowledge::Outdated,
        }
    }

    fn change(&self) -> Operation<()> {
        self.court.news.next_change().boxed_local()
    }

    fn deliver(&self) {
        let news = ServerDbInfo::clone(&self.court.news.get().0);
        let asked = self.asked.take().into_iter();
        asked.for_each(|asked| asked.caller.answer(Ok(news.clone())));
    }
}

impl Bench {
    pub fn new(court: Rc<Court>, whereabouts: Whereabouts, defeat: Eventual<()>) -> Self {
        Self {
            pinged: Cell::new(court.host().now()),
            court,
            desk: Rc::default(),
            whereabouts,
            defeat,
            failure: Rc::default(),
        }
    }

    fn next<Q: Request + 'static>(
        &self,
        inbox: impl Fn(&Inboxes) -> &Inbox<Q> + 'static,
        slot: impl Fn(&Desk) -> &Slot<Q> + 'static,
    ) -> Operation<()> {
        let (inboxes, desk) = (self.court.inboxes.clone(), self.desk.clone());
        async move {
            let asked = inbox(&inboxes).next().await?;
            slot(&desk).replace(Some(asked));
            Ok(())
        }
        .boxed_local()
    }

    fn next_ping(&self) -> Operation<()> {
        let due = self.pinged.get() + PING_INTERVAL;
        let host = self.court.host();
        host.pause((due - host.now()).max(0.0), Priority::DEFAULT_DELAY)
    }

    fn welcome(&self, asked: Option<&Asked<ClientInfoRequest>>) {
        let mut visitors = self.court.visitors.borrow_mut();
        let now = self.court.host().now();
        let visitor = asked.and_then(|asked| Some((asked.caller.place()?, &asked.request)));
        visitor.into_iter().for_each(|(place, request)| {
            visitors.welcome(place.contact.primary, now, request.clone());
        });
    }

    fn fill_from<Q: Request>(
        &self,
        slot: &Slot<Q>,
        host: impl Fn(&Rc<Court>, &Q) -> Result<Q::Reply, Fault>,
    ) -> Result<(), Fault> {
        let asked = slot.borrow();
        let reply = asked
            .as_ref()
            .map(|asked| host(&self.court, &asked.request));
        drop(asked);
        let reply = reply.transpose()?;
        let answered = slot.take().zip(reply).into_iter();
        answered.for_each(|(asked, reply)| asked.caller.answer(Ok(reply)));
        Ok(())
    }

    fn end_role(&self, reason: &str, departure: Departure, fault: Option<Fault>) {
        self.court.household.end(Ending {
            role: Role::ClusterController,
            id: self.court.id,
            reason: reason.to_owned(),
            departure,
            fault,
        });
    }

    fn report_missing(&self, severity: Severity, vacancy: Vacancy, fault: &Fault) {
        let kind = match (severity, vacancy) {
            (Severity::Error, Vacancy::Storage) => c"RecruitStorageError",
            (Severity::Error, Vacancy::BlobWorker) => c"RecruitBlobWorkerError",
            (_, Vacancy::Storage) => c"RecruitStorageNotAvailable",
            (_, Vacancy::BlobWorker) => c"RecruitBlobWorkerNotAvailable",
        };
        let missing = Event::new(severity, kind)
            .about(self.court.about())
            .because(*fault);
        self.court.host().report(missing);
    }
}

impl Headquarters for Bench {
    fn open(&self) {
        let court = &self.court;
        court.crew.add(press(court).run());
        let knobs = open(&court.household, &court.voice(), &court.cluster);
        court.crew.add(knobs.failure());
        court.knobs.replace(Some(knobs));
        hang(court);
        court.crew.add(keep_roster(court.clone()));
        tell(court);
        staff_offices(court);
        let dynasty = dynasty(court, self.whereabouts.clone());
        court.crew.add(dynasty.endure());
        court.crew.add(refresh(
            court.host().clone(),
            Role::ClusterController,
            court.id,
        ));
    }

    fn listen(&self, call: Call) -> Operation<()> {
        match call {
            Call::Failure => {
                let (failed, kept) = (self.court.crew.failure(), self.failure.clone());
                async move {
                    kept.set(failed.await.err());
                    Ok(())
                }
                .boxed_local()
            }
            Call::Database => self.next(|inboxes| &inboxes.databases, |desk| &desk.databases),
            Call::Storage => self.next(|inboxes| &inboxes.storage, |desk| &desk.storage),
            Call::BlobWorker => {
                self.next(|inboxes| &inboxes.blob_workers, |desk| &desk.blob_workers)
            }
            Call::Registration => {
                self.next(|inboxes| &inboxes.registrations, |desk| &desk.registrations)
            }
            Call::Workers => self.next(|inboxes| &inboxes.workers, |desk| &desk.workers),
            Call::ClientWorkers => self.next(
                |inboxes| &inboxes.client_workers,
                |desk| &desk.client_workers,
            ),
            Call::Ping => self.next_ping(),
            Call::Master => self.next(|inboxes| &inboxes.masters, |desk| &desk.masters),
            Call::Health => {
                let inboxes = self.court.inboxes.clone();
                async move { inboxes.healths.next().await.map(drop) }.boxed_local()
            }
            Call::ServerInfo => self.next(
                |inboxes| &inboxes.database_infos,
                |desk| &desk.database_infos,
            ),
            Call::Defeat => self.defeat.clone().into_future().boxed_local(),
            Call::Greeting => self.next(|inboxes| &inboxes.greetings, |desk| &desk.greetings),
        }
    }

    fn failure(&self) -> Option<Fault> {
        self.failure.get()
    }

    fn end(&self, end: End) {
        let reason = match end {
            End::Stopped => "Stop Received Signal",
            End::Replaced => "Leader Replaced",
        };
        self.end_role(reason, Departure::Expected, None);
    }

    fn end_failed(&self, fault: &Fault) {
        self.end_role("Stop Received Error", Departure::Unexpected, Some(*fault));
    }

    fn open_database(&self) {
        let knobs = &self.court.household.knobs;
        let patience = knobs.get(&table::COORDINATOR_REGISTER_INTERVAL);
        let asked = self.desk.databases.take();
        self.welcome(asked.as_ref());
        let reader = ClientReader {
            court: self.court.clone(),
            asked: RefCell::new(asked),
        };
        self.court.crew.add(deliver(reader, patience));
    }

    fn register_worker(&self) {
        let asked = self.desk.registrations.take().into_iter();
        asked.for_each(|asked| {
            let applicant = Applicant::new(self.court.clone(), asked);
            self.court.crew.add(enrol(applicant));
        });
    }

    fn list_workers(&self) {
        let asked = self.desk.workers.take().into_iter();
        asked.for_each(|Asked { request, caller }| {
            let roll = self.court.roll.borrow();
            let details = roll.values().map(|enrolled| enrolled.details.clone());
            let testers_only = request.flags & TESTERS_ONLY != 0;
            let wanted = details.filter(|details| {
                !testers_only || Class::coded(details.class.class) == Class::Tester
            });
            caller.answer(Ok(Workers {
                workers: wanted.collect(),
            }));
        });
    }

    fn list_client_workers(&self) {
        let roll = self.court.roll.borrow();
        let details = roll.values().map(|enrolled| &enrolled.details);
        let servers = details.filter(|details| Class::coded(details.class.class) != Class::Tester);
        let workers = servers
            .map(|details| details.worker.client.clone())
            .collect();
        let asked = self.desk.client_workers.take();
        asked
            .map(|asked| asked.caller)
            .into_iter()
            .for_each(|caller: Caller<ClientWorkers>| {
                caller.answer(Ok(ClientWorkers {
                    workers: Vec::clone(&workers),
                }));
            });
    }

    fn ping_workers(&self) {
        let court = &self.court;
        let step = court.step.replace(court.step.get() + 1);
        let ping = CoordinationPing {
            controller: court.id,
            step,
        };
        court.roll.borrow().values().for_each(|enrolled| {
            let place = court
                .host()
                .place(&enrolled.details.worker.coordination_ping);
            let sent = place.send(&court.household.network, &ping, Manner::Connected);
            sent.unwrap_or_default();
        });
        self.pinged.set(court.host().now());
        let sent = Event::info(c"CoordinationPingSent")
            .about(court.about())
            .detail(c"TimeStep", step);
        court.host().report(sent);
    }

    fn register_master(&self) {
        let asked = self.desk.masters.take().into_iter();
        asked.for_each(|asked| asked.caller.answer(Ok(Void {})));
    }

    fn record_health(&self) {}

    fn send_server_info(&self) {
        let reader = ServerReader {
            court: self.court.clone(),
            asked: RefCell::new(self.desk.database_infos.take()),
        };
        self.court.crew.add(deliver(reader, SERVER_PATIENCE));
    }

    fn greet(&self) {
        let asked = self.desk.greetings.take().into_iter();
        asked.for_each(|asked| asked.caller.answer(Ok(Void {})));
    }

    fn supply(&self) -> Supply {
        match self.court.supplies.get() {
            Supplies::Known => Supply::Known,
            Supplies::Unknown => Supply::Unknown,
        }
    }

    fn need(&self, vacancy: Vacancy) -> Need {
        let asked = self.desk.storage.borrow();
        let critical = asked.as_ref().map(|asked| asked.request.critical);
        match (vacancy, critical) {
            (Vacancy::Storage, Some(Flag::On)) => Need::Critical,
            _ => Need::Ordinary,
        }
    }

    fn fill(&self, vacancy: Vacancy) -> Result<(), Fault> {
        match vacancy {
            Vacancy::Storage => self.fill_from(&self.desk.storage, storage_host),
            Vacancy::BlobWorker => self.fill_from(&self.desk.blob_workers, blob_host),
        }
    }

    fn postpone(&self, vacancy: Vacancy, fault: &Fault) {
        let patience = self.court.household.knobs.get(&table::RECRUITMENT_TIMEOUT);
        let deadline = self.court.host().now() + patience;
        let mut waiting = self.court.waiting.borrow_mut();
        match vacancy {
            Vacancy::Storage => {
                let asked = self.desk.storage.take().into_iter();
                let petitions = asked.map(|asked| Petition::until(deadline, asked));
                waiting.storage.extend(petitions);
            }
            Vacancy::BlobWorker => {
                let asked = self.desk.blob_workers.take().into_iter();
                let petitions = asked.map(|asked| Petition::until(deadline, asked));
                waiting.blob_workers.extend(petitions);
            }
        }
        drop(waiting);
        self.report_missing(Severity::Warning, vacancy, fault);
    }

    fn report_unfilled(&self, vacancy: Vacancy, fault: &Fault) {
        self.report_missing(Severity::Error, vacancy, fault);
    }
}
