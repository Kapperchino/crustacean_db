use std::{cell::RefCell, collections::BTreeMap, path::PathBuf, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    restore::{
        applier::Applier,
        candidate::Candidate,
        controller::Controller,
        loader::Loader,
        role::{Novelty, Title},
        worker::{Barracks, Offer, Post, work},
    },
    uid::Uid as OfficialId,
};
use crustacean_native_backup::storeroom::Storeroom;
use crustacean_native_coordinator::presence::stream;
use crustacean_native_database::database::NativeDatabase;
use crustacean_native_network::station::NativeNetwork;
use crustacean_runtime::{event::Event, fault::Fault, host::Host};
use crustacean_transport::station::Station;
use crustacean_wire::{
    address::RequestStream,
    interface::restore::{
        RecruitRestoreRoleReply, RestoreApplierInterface, RestoreControllerInterface,
        RestoreLoaderInterface, RestoreNode, RestoreRole, RestoreSimpleRequest,
        RestoreWorkerInterface,
    },
    uid::Uid,
};

use crate::{blob_manager::peers::official, voice::Voice};

use self::{
    errands::{Errand, Errands, novelty},
    fleet::NativeFleet,
    loading::{NativeLoading, Peers},
    mail::{
        ApplierInboxes, ApplierMail, Invitation, LoaderInboxes, LoaderMail, SampleMail,
        WorkerInboxes, WorkerMail, opened,
    },
    settings::RestoreSettings,
    stored::StoredWorker,
    surroundings::NativeSurroundings,
};

pub mod errands;
pub mod fleet;
pub mod loading;
pub mod mail;
pub mod settings;
pub mod stored;
pub mod surroundings;

const MOST_ROWS: usize = 1_000_000;

struct Quarters {
    network: NativeNetwork,
    database: NativeDatabase,
    storeroom: Storeroom,
    settings: RestoreSettings,
    voice: Voice,
    interface: RestoreWorkerInterface,
    mail: WorkerMail,
    workers: RefCell<BTreeMap<OfficialId, RestoreWorkerInterface>>,
    loader: RefCell<Option<RestoreLoaderInterface>>,
    applier: RefCell<Option<RestoreApplierInterface>>,
}

#[derive(Clone)]
pub struct NativeBarracks(Rc<Quarters>);

pub struct Enlisting {
    pub network: NativeNetwork,
    pub cluster_file: PathBuf,
    pub credentials: Vec<String>,
    pub settings: RestoreSettings,
}

fn explain(fault: Fault) -> String {
    fault.code.description().to_owned()
}

impl NativeBarracks {
    fn at(&self, token: Uid) -> RequestStream {
        stream(self.0.network.station().contact())(token)
    }

    fn surroundings(&self, title: Title, id: Uid) -> NativeSurroundings {
        let voice = Voice {
            host: self.0.voice.host.clone(),
            id,
        };
        NativeSurroundings::new(title, voice, &self.0.database)
    }

    fn show(&self, id: Uid, shown: &[(&'static str, &RequestStream)]) {
        shown.iter().for_each(|(name, stream)| {
            let event = Event::info(c"DumpToken")
                .about([id.first, id.second])
                .detail(c"Name", *name)
                .detail(c"Token", stream.endpoint.token.to_string());
            self.0.voice.host.report(event);
        });
    }
}

impl Barracks for NativeBarracks {
    type Host = Voice;
    type Database = NativeDatabase;
    type Invitation = Invitation;
    type Mail = WorkerMail;
    type Loading = NativeLoading;
    type LoaderMail = LoaderMail;
    type Applying = NativeSurroundings;
    type ApplierMail = ApplierMail;
    type Fleet = NativeFleet;
    type SampleMail = SampleMail;
    type Greetings = Errands<RestoreSimpleRequest, Novelty>;

    fn host(&self) -> &Voice {
        &self.0.voice
    }

    fn id(&self) -> OfficialId {
        official(self.0.interface.id)
    }

    fn protect(&self) {}

    fn candidate(&self) -> Candidate<Voice, NativeDatabase> {
        Candidate {
            host: self.0.voice.clone(),
            database: self.0.database.clone(),
            id: self.id(),
            interface: Bytes::from(&StoredWorker(self.0.interface.clone())),
            row_limit: MOST_ROWS,
            explain,
        }
    }

    fn expect_leader(&self) {}

    fn recognize(&self, stored: &Bytes) -> Result<OfficialId, Fault> {
        StoredWorker::try_from(stored).map(|StoredWorker(leader)| official(leader.id))
    }

    fn enlist(&self, stored: &Bytes) -> Result<(), Fault> {
        let StoredWorker(worker) = StoredWorker::try_from(stored)?;
        let mut workers = self.0.workers.borrow_mut();
        workers.entry(official(worker.id)).or_insert(worker);
        Ok(())
    }

    fn greetings(&self) -> Self::Greetings {
        let workers = self.0.workers.borrow();
        let errands = workers.iter().map(|(id, worker)| Errand {
            to: *id,
            door: worker.heartbeat.clone(),
            request: Rc::new(|reply| RestoreSimpleRequest { reply }),
        });
        Errands {
            network: self.0.network.clone(),
            name: "RestoreSimpleRequest",
            errands: errands.collect(),
            answer: novelty,
        }
    }

    fn command(&self) -> Post<Controller<NativeFleet>, SampleMail> {
        let samples = opened(&self.0.network);
        let id = Uid::random();
        let controller = RestoreControllerInterface {
            node: RestoreNode {
                id,
                role: RestoreRole::Controller,
            },
            samples: self.at(samples.token()),
        };
        self.show(id, &[("recruited.samples", &controller.samples)]);
        let fleet = NativeFleet::new(
            self.surroundings(Title::Controller, id),
            &self.0.network,
            &self.0.storeroom,
            controller,
            self.0.workers.borrow().clone(),
            self.0.settings,
        );
        Post {
            role: Controller::new(fleet, official(id), self.0.settings.controller()),
            mail: SampleMail(Rc::new(samples)),
        }
    }

    fn mail(&self) -> WorkerMail {
        self.0.mail.clone()
    }

    fn offer(&self, invitation: &Invitation) -> Offer {
        Offer {
            title: match invitation.request.role {
                RestoreRole::Loader => Title::Loader,
                RestoreRole::Applier => Title::Applier,
                _ => Title::Controller,
            },
            position: invitation.request.node_index,
        }
    }

    fn describe(&self, invitation: &Invitation) -> String {
        let request = &invitation.request;
        let role = match request.role {
            RestoreRole::Controller => "Controller",
            RestoreRole::Loader => "Loader",
            RestoreRole::Applier => "Applier",
            _ => "Invalid",
        };
        let index = request.node_index;
        format!("RestoreRecruitRoleRequest role:{role} nodeIndex:{index}")
    }

    fn hire_loader(&self, invitation: &Invitation) -> Post<Loader<NativeLoading>, LoaderMail> {
        let (network, id) = (&self.0.network, Uid::random());
        let peers = Peers::new(invitation.request.controller.clone());
        let inboxes = LoaderInboxes {
            id,
            peers: peers.clone(),
            heartbeats: opened(network),
            systems: opened(network),
            loads: opened(network),
            sends: opened(network),
            beginnings: opened(network),
            batch_endings: opened(network),
            finishes: opened(network),
        };
        let collecting = opened::<RestoreSimpleRequest>(network);
        let interface = RestoreLoaderInterface {
            node: RestoreNode {
                id,
                role: RestoreRole::Loader,
            },
            heartbeat: self.at(inboxes.heartbeats.token()),
            update_system_info: self.at(inboxes.systems.token()),
            load_file: self.at(inboxes.loads.token()),
            send_mutations: self.at(inboxes.sends.token()),
            begin_version_batch: self.at(inboxes.beginnings.token()),
            finish_version_batch: self.at(inboxes.batch_endings.token()),
            collect_interfaces: self.at(collecting.token()),
            finish_restore: self.at(inboxes.finishes.token()),
        };
        let shown = [
            ("recruited.heartbeat", &interface.heartbeat),
            (
                "recruited.updateRestoreSysInfo",
                &interface.update_system_info,
            ),
            ("recruited.initVersionBatch", &interface.begin_version_batch),
            ("recruited.loadFile", &interface.load_file),
            ("recruited.sendMutations", &interface.send_mutations),
            ("recruited.initVersionBatch", &interface.begin_version_batch),
            (
                "recruited.finishVersionBatch",
                &interface.finish_version_batch,
            ),
            (
                "recruited.collectRestoreRoleInterfaces",
                &interface.collect_interfaces,
            ),
            ("recruited.finishRestore", &interface.finish_restore),
        ];
        self.show(id, &shown);
        self.0.loader.replace(Some(interface));
        let loading = NativeLoading::new(
            self.surroundings(Title::Loader, id),
            network,
            &self.0.storeroom,
            peers,
            self.0.settings,
        );
        Post {
            role: Loader::new(loading, official(id), self.0.settings.loader()),
            mail: LoaderMail(Rc::new(inboxes)),
        }
    }

    fn hire_applier(&self, _: &Invitation) -> Post<Applier<NativeSurroundings>, ApplierMail> {
        let (network, id) = (&self.0.network, Uid::random());
        let inboxes = ApplierInboxes {
            id,
            heartbeats: opened(network),
            shipments: opened(network),
            writes: opened(network),
            rates: opened(network),
            beginnings: opened(network),
            finishes: opened(network),
        };
        let collecting = opened::<RestoreSimpleRequest>(network);
        let interface = RestoreApplierInterface {
            node: RestoreNode {
                id,
                role: RestoreRole::Applier,
            },
            heartbeat: self.at(inboxes.heartbeats.token()),
            send_mutation_vector: self.at(inboxes.shipments.token()),
            apply_to_database: self.at(inboxes.writes.token()),
            begin_version_batch: self.at(inboxes.beginnings.token()),
            collect_interfaces: self.at(collecting.token()),
            finish_restore: self.at(inboxes.finishes.token()),
            update_rate: self.at(inboxes.rates.token()),
        };
        let shown = [
            ("recruited.heartbeat", &interface.heartbeat),
            (
                "recruited.sendMutationVector",
                &interface.send_mutation_vector,
            ),
            ("recruited.applyToDB", &interface.apply_to_database),
            ("recruited.initVersionBatch", &interface.begin_version_batch),
            (
                "recruited.collectRestoreRoleInterfaces",
                &interface.collect_interfaces,
            ),
            ("recruited.finishRestore", &interface.finish_restore),
        ];
        self.show(id, &shown);
        self.0.applier.replace(Some(interface));
        let surroundings = self.surroundings(Title::Applier, id);
        Post {
            role: Applier::new(surroundings, official(id), self.0.settings.applier()),
            mail: ApplierMail(Rc::new(inboxes)),
        }
    }

    fn accept(&self, invitation: Invitation, novelty: Novelty) {
        let loader = self.0.loader.borrow().clone();
        let applier = self.0.applier.borrow().clone();
        let applier = applier.filter(|_| loader.is_none());
        let hired = loader.as_ref().map(|loader| &loader.node);
        let hired = hired.or(applier.as_ref().map(|applier| &applier.node));
        let node = hired.cloned().unwrap_or(RestoreNode {
            id: self.0.interface.id,
            role: RestoreRole::Invalid,
        });
        let id = match novelty {
            Novelty::New => node.id,
            Novelty::Repeated => self.0.interface.id,
        };
        invitation.caller.answer(Ok(RecruitRestoreRoleReply {
            id,
            role: node.role,
            loader,
            applier,
        }));
    }
}

pub async fn serve(enlisting: Enlisting) -> Result<(), Fault> {
    let Enlisting {
        network,
        cluster_file,
        credentials,
        settings,
    } = enlisting;
    let host = network.station().clone();
    let id = Uid::random();
    let database = NativeDatabase::open_for_system(&network, cluster_file)?;
    let clerk = host.clerk()?;
    let storeroom = Storeroom::open(host.clone(), clerk, None, credentials, Rc::default());
    let inboxes = WorkerInboxes {
        id,
        heartbeats: opened(&network),
        recruits: opened(&network),
        endings: opened(&network),
    };
    let own = stream(host.contact());
    let interface = RestoreWorkerInterface {
        id,
        heartbeat: own(inboxes.heartbeats.token()),
        recruit_role: own(inboxes.recruits.token()),
        terminate: own(inboxes.endings.token()),
    };
    let barracks = NativeBarracks(Rc::new(Quarters {
        network,
        database: database.clone(),
        storeroom,
        settings,
        voice: Voice { host, id },
        interface,
        mail: WorkerMail(Rc::new(inboxes)),
        workers: RefCell::default(),
        loader: RefCell::default(),
        applier: RefCell::default(),
    }));
    let worked = work(barracks, settings.worker()).await;
    database.close();
    worked
}
