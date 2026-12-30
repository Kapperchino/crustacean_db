use std::{
    cell::{Cell, OnceCell, RefCell},
    collections::BTreeMap,
    path::PathBuf,
    rc::{Rc, Weak},
};

use crustacean_event_log::log::EventLog;
use crustacean_knobs::book::Knobs;
use crustacean_native_backup::storeroom::Storeroom;
use crustacean_native_coordinator::audience::{Elected, Foyer};
use crustacean_native_network::station::{Native, NativeNetwork};
use crustacean_native_web::store::Books;
use crustacean_runtime::{crew::Crew, fault::Fault, promise::Promise, trigger::Watched};
use crustacean_wire::{
    domain::Flag,
    interface::{
        blob_manager::{BlobManagerInterface, BlobMigratorInterface},
        common::LocalityData,
        consistency_scan::ConsistencyScanInterface,
        coordination::EncryptKeyProxyInterface,
        database_info::ServerDbInfo,
        distributor::DataDistributorInterface,
        ratekeeper::RatekeeperInterface,
        worker::{ControllerInterface, PriorityInfo},
    },
    packet::decode,
    uid::Uid,
};
use crustacean_worker::{
    database_info::Edition,
    role::{Beginning, Ending, Role, Roster},
};

use crate::{
    blob_worker::settings::BlobSettings, class::Class, folder::DataFolder, histograms::Histograms,
    key_proxy::settings::KeySettings, key_ring::KeyCache, log::standing::Standing,
    storage::server::Server, suitability::Company, tuning::Tuning, voice::Voice,
};

const VERSION: usize = 8;
pub const UNRANKED: PriorityInfo = PriorityInfo {
    class_fitness: 2,
    is_excluded: Flag::Off,
    datacenter_fitness: 3,
};

#[derive(Clone, Debug)]
pub struct News(pub Rc<ServerDbInfo>);

impl PartialEq for News {
    fn eq(&self, Self(other): &Self) -> bool {
        self.0.id == other.id
    }
}

impl News {
    pub fn edition(&self) -> Edition {
        Edition {
            generation: self.0.generation,
            controller: identity(&self.0.controller),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reboot {
    pub seconds: u32,
}

pub struct Household {
    pub network: NativeNetwork,
    pub log: Rc<EventLog>,
    pub foyer: Rc<Foyer>,
    pub folder: DataFolder,
    pub cluster_file: PathBuf,
    pub class: Class,
    pub company: Company,
    pub memory: u64,
    pub programs: String,
    pub locality: LocalityData,
    pub news: Watched<Option<News>>,
    pub cluster_id: Watched<Option<Uid>>,
    pub reboot: Promise<Reboot>,
    pub crew: Crew,
    pub roster: RefCell<Roster>,
    pub logging_interval: Cell<f64>,
    pub worker: OnceCell<Uid>,
    pub tuning: Tuning,
    pub knobs: Rc<Knobs>,
    pub keys: KeySettings,
    pub blobs: BlobSettings,
    pub blob_worker: Cell<Vacancy>,
    pub blob_manager: Watched<Option<BlobManagerInterface>>,
    pub latest_blob_manager: Cell<Option<Uid>>,
    pub blob_migrator: Watched<Option<BlobMigratorInterface>>,
    pub key_cache: KeyCache,
    pub blob_credentials: Vec<String>,
    pub books: Rc<Books>,
    pub histograms: Rc<Histograms>,
    pub busyness: Rc<Cell<f64>>,
    pub ratekeeper: Watched<Option<RatekeeperInterface>>,
    pub consistency_scan: Watched<Option<ConsistencyScanInterface>>,
    pub key_proxy: Watched<Option<EncryptKeyProxyInterface>>,
    pub distributor: Watched<Option<DataDistributorInterface>>,
    pub priority: Watched<PriorityInfo>,
    pub logs: Watched<Standing>,
    pub storage: Watched<Standing>,
    pub storages: RefCell<BTreeMap<Uid, Weak<Server<Voice>>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Vacancy {
    Open,
    Taken,
}

fn identity(controller: &ControllerInterface) -> Uid {
    controller.client.open_database.endpoint.token
}

fn abbreviation(role: Role) -> Option<&'static str> {
    match role {
        Role::Worker | Role::SharedTransactionLog => None,
        Role::StorageServer => Some("SS"),
        Role::TestingStorageServer => Some("ST"),
        Role::TransactionLog => Some("TL"),
        Role::CommitProxy => Some("CP"),
        Role::GrvProxy => Some("GP"),
        Role::Master => Some("MS"),
        Role::Resolver => Some("RV"),
        Role::ClusterController => Some("CC"),
        Role::Tester => Some("TS"),
        Role::LogRouter => Some("LR"),
        Role::DataDistributor => Some("DD"),
        Role::Ratekeeper => Some("RK"),
        Role::BlobManager => Some("BM"),
        Role::BlobWorker => Some("BW"),
        Role::BlobMigrator => Some("MG"),
        Role::StorageCache => Some("SC"),
        Role::Coordinator => Some("CD"),
        Role::Backup => Some("BK"),
        Role::EncryptKeyProxy => Some("EP"),
        Role::ConsistencyScan => Some("CS"),
    }
}

impl Household {
    pub fn host(&self) -> &Native {
        self.network.station()
    }

    pub fn storeroom(&self) -> Result<Storeroom, Fault> {
        let (host, credentials) = (self.host().clone(), self.blob_credentials.clone());
        let clerk = host.clerk()?;
        let storeroom = Storeroom::open(host, clerk, None, credentials, Rc::default());
        Ok(storeroom.sharing(self.books.clone()))
    }

    pub fn controller(&self) -> Option<ControllerInterface> {
        let Elected(leader) = self.foyer.leader.get()?;
        let information = leader.information;
        let encoded = (information.len() > VERSION).then(|| information.slice(VERSION..))?;
        decode(encoded).ok()
    }

    pub fn controller_id(&self) -> Option<Uid> {
        self.controller().as_ref().map(identity)
    }

    pub fn begin(&self, beginning: Beginning) {
        abbreviation(beginning.role)
            .into_iter()
            .for_each(|role| self.log.add_role(role));
        self.roster.borrow_mut().begin(self.host(), beginning);
    }

    pub fn end(&self, ending: Ending) {
        let (role, id) = (ending.role, ending.id);
        self.roster.borrow_mut().end(self.host(), ending);
        abbreviation(role)
            .into_iter()
            .for_each(|role| self.log.remove_role(role));
        self.log.forget(&id.abbreviated());
    }
}
