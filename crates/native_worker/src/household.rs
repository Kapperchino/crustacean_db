use std::{
    cell::{Cell, OnceCell, RefCell},
    path::PathBuf,
    rc::Rc,
};

use crustacean_event_log::log::EventLog;
use crustacean_native_coordinator::audience::{Elected, Foyer};
use crustacean_native_network::station::{Native, NativeNetwork};
use crustacean_runtime::{crew::Crew, promise::Promise, trigger::Watched};
use crustacean_wire::{
    interface::{
        common::LocalityData, consistency_scan::ConsistencyScanInterface,
        database_info::ServerDbInfo, ratekeeper::RatekeeperInterface, worker::ControllerInterface,
    },
    packet::decode,
    uid::Uid,
};
use crustacean_worker::{
    database_info::Edition,
    role::{Beginning, Ending, Role, Roster},
};

use crate::{
    class::Class, folder::DataFolder, histograms::Histograms, log::standing::Standing,
    suitability::Company, trade::Trade, tuning::Tuning,
};

const VERSION: usize = 8;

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
    pub histograms: Rc<Histograms>,
    pub busyness: Rc<Cell<f64>>,
    pub ratekeeper: Watched<Option<RatekeeperInterface>>,
    pub consistency_scan: Watched<Option<ConsistencyScanInterface>>,
    pub logs: Watched<Standing>,
    pub storage: Watched<Standing>,
    pub trade: Watched<Trade>,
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
