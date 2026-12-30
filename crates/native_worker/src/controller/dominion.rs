use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_cluster_controller::{incumbents::Stage, muster::DataCenter};
use crustacean_core::{
    key::KeyRange,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_native_database::blueprint::Plan;
use crustacean_native_network::station::NativeNetwork;
use crustacean_runtime::{
    crew::Crew,
    event::Event,
    fault::Fault,
    host::Host,
    promise::Promise,
    trigger::{Trigger, Watched},
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        master::{LifetimeToken, MasterInterface},
        proxy::{CommitProxyInterface, GrvProxyInterface, MutationRecord},
        recruitment::RecruitFromConfigurationReply,
        resolver::ResolverInterface,
        settings::EncryptionMode,
        storage::StorageServerInterface,
    },
};

use super::{court::Court, generation::Ledger, lineage::Lineage};
use crate::{
    log_adapter::StateLog,
    state_world::{StateWorld, spelled},
    voice::Voice,
};

pub const STATE: &str = "MasterRecoveryState";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i64)]
pub enum Status {
    ReadingCoordinatedState,
    LockingCoordinatedState,
    LockingOldTransactionServers,
    ReadingTransactionSystemState,
    ConfigurationMissing,
    ConfigurationNeverCreated,
    ConfigurationInvalid,
    RecruitingTransactionServers,
    InitializingTransactionServers,
    RecoveryTransaction,
    WritingCoordinatedState,
    AcceptingCommits,
    AllLogsRecruited,
    StorageRecovered,
    FullyRecovered,
}

impl Status {
    fn name(self) -> &'static str {
        match self {
            Self::ReadingCoordinatedState => "reading_coordinated_state",
            Self::LockingCoordinatedState => "locking_coordinated_state",
            Self::LockingOldTransactionServers => "locking_old_transaction_servers",
            Self::ReadingTransactionSystemState => "reading_transaction_system_state",
            Self::ConfigurationMissing => "configuration_missing",
            Self::ConfigurationNeverCreated => "configuration_never_created",
            Self::ConfigurationInvalid => "configuration_invalid",
            Self::RecruitingTransactionServers => "recruiting_transaction_servers",
            Self::InitializingTransactionServers => "initializing_transaction_servers",
            Self::RecoveryTransaction => "recovery_transaction",
            Self::WritingCoordinatedState => "writing_coordinated_state",
            Self::AcceptingCommits => "accepting_commits",
            Self::AllLogsRecruited => "all_logs_recruited",
            Self::StorageRecovered => "storage_recovered",
            Self::FullyRecovered => "fully_recovered",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Creation {
    Before,
    Now,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Blueprint {
    Unread,
    Read,
}

#[derive(Clone, Default)]
pub struct Frontends {
    pub commit_proxies: Vec<CommitProxyInterface>,
    pub grv_proxies: Vec<GrvProxyInterface>,
    pub resolvers: Vec<ResolverInterface>,
}

#[derive(Clone, Debug, Default)]
pub struct Change {
    pub mutations: Vec<MutationRecord>,
    pub write_conflicts: Vec<KeyRange>,
}

#[derive(Clone, Copy, Debug)]
pub struct Bounds {
    pub epoch: Option<i64>,
    pub end: Version,
    pub first: Version,
}

#[derive(Clone)]
pub struct Metadata {
    pub log: Rc<StateLog>,
    pub world: StateWorld,
}

pub struct Dominion {
    pub court: Rc<Court>,
    pub voice: Voice,
    pub ledger: Rc<Ledger>,
    pub crew: Rc<Crew>,
    pub master: MasterInterface,
    pub lifetime: LifetimeToken,
    pub stage: Cell<Stage>,
    pub creation: Cell<Creation>,
    pub blueprint: Cell<Blueprint>,
    pub plan: RefCell<Plan>,
    pub original_plan: RefCell<Plan>,
    pub bounds: Cell<Bounds>,
    pub localities: RefCell<BTreeMap<DataCenter, Locality>>,
    pub tags: RefCell<Vec<Tag>>,
    pub primary_locality: Cell<Locality>,
    pub home: RefCell<DataCenter>,
    pub frontends: RefCell<Frontends>,
    pub provisional: RefCell<Frontends>,
    pub recruits: RefCell<Option<RecruitFromConfigurationReply>>,
    pub seeds: RefCell<Vec<StorageServerInterface>>,
    pub changes: RefCell<Vec<Change>>,
    pub coordinators: Bytes,
    pub logs: RefCell<Option<Rc<Lineage>>>,
    pub metadata: RefCell<Option<Metadata>>,
    pub registering: Trigger,
    pub registrations: Cell<i64>,
    pub stalled: Watched<Flag>,
    pub durable: Promise<()>,
}

pub struct Founding {
    pub court: Rc<Court>,
    pub voice: Voice,
    pub ledger: Rc<Ledger>,
    pub crew: Rc<Crew>,
    pub master: MasterInterface,
    pub coordinators: Bytes,
}

fn missing(what: &str) -> Fault {
    Fault::violated(&format!("a recovery has {what} by now"))
}

impl Dominion {
    pub fn found(founding: Founding) -> Result<Rc<Self>, Fault> {
        let Founding {
            court,
            voice,
            ledger,
            crew,
            master,
            coordinators,
        } = founding;
        let plan = Plan::stored(&voice, &court.database.tuning().usual_roles, &[])?;
        Ok(Rc::new(Self {
            lifetime: court.news.get().0.master_lifetime.clone(),
            court,
            voice,
            ledger,
            crew,
            master,
            stage: Cell::new(Stage::Uninitialized),
            creation: Cell::new(Creation::Before),
            blueprint: Cell::new(Blueprint::Unread),
            original_plan: RefCell::new(plan.clone()),
            plan: RefCell::new(plan),
            bounds: Cell::new(Bounds {
                epoch: None,
                end: Version(0),
                first: Version(0),
            }),
            localities: RefCell::default(),
            tags: RefCell::default(),
            primary_locality: Cell::new(Locality::INVALID),
            home: RefCell::default(),
            frontends: RefCell::default(),
            provisional: RefCell::default(),
            recruits: RefCell::default(),
            seeds: RefCell::default(),
            changes: RefCell::default(),
            coordinators,
            logs: RefCell::default(),
            metadata: RefCell::default(),
            registering: Trigger::default(),
            registrations: Cell::default(),
            stalled: Watched::new(Flag::Off),
            durable: Promise::default(),
        }))
    }

    pub fn network(&self) -> &NativeNetwork {
        &self.court.household.network
    }

    pub fn announce(&self, status: Status) -> Event {
        Event::info(c"MasterRecoveryState")
            .detail(c"StatusCode", status as i64)
            .detail(c"Status", status.name())
            .tracked(STATE.to_owned())
    }

    pub fn report(&self, event: Event) {
        self.voice.report(event);
    }

    pub fn recovery_count(&self) -> u64 {
        self.ledger.current.borrow().recovery_count
    }

    pub fn recruits(&self) -> Result<RecruitFromConfigurationReply, Fault> {
        let recruits = self.recruits.borrow().clone();
        recruits.ok_or_else(|| missing("recruits"))
    }

    pub fn logs(&self) -> Result<Rc<Lineage>, Fault> {
        let logs = self.logs.borrow().clone();
        logs.ok_or_else(|| missing("its own logs"))
    }

    pub fn metadata(&self) -> Result<Metadata, Fault> {
        let metadata = self.metadata.borrow().clone();
        metadata.ok_or_else(|| missing("its metadata"))
    }

    pub fn stored(&self, key: &[u8]) -> Option<Bytes> {
        let metadata = self.metadata.borrow();
        metadata.as_ref()?.world.store.get(key)
    }

    pub fn described_plan(&self) -> String {
        let plan = self.plan.borrow();
        let rows = plan.rows().iter();
        let shown = rows.map(|(key, value)| {
            let name = key.strip_prefix(b"\xff/conf/").unwrap_or(key);
            format!("{}={}", spelled(name), spelled(value))
        });
        shown.collect::<Vec<_>>().join(" ")
    }

    pub fn changed(&self) -> Vec<MutationRecord> {
        let changes = self.changes.borrow();
        let mutations = changes.iter().flat_map(|change| &change.mutations);
        mutations.cloned().collect()
    }

    pub fn encryption(&self) -> EncryptionMode {
        super::translation::encryption(&self.plan.borrow())
    }
}
