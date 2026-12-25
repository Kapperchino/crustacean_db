use std::{collections::BTreeSet, ffi::CStr, ffi::CString};

use crustacean_runtime::{
    event::{Event, Reporter, Value},
    fault::Fault,
    host::Host,
};
use crustacean_wire::uid::Uid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Worker,
    StorageServer,
    TestingStorageServer,
    TransactionLog,
    SharedTransactionLog,
    CommitProxy,
    GrvProxy,
    Master,
    Resolver,
    ClusterController,
    Tester,
    LogRouter,
    DataDistributor,
    Ratekeeper,
    BlobManager,
    BlobWorker,
    BlobMigrator,
    StorageCache,
    Coordinator,
    Backup,
    EncryptKeyProxy,
    ConsistencyScan,
}

impl Role {
    pub const ALL: [Self; 22] = [
        Self::Worker,
        Self::StorageServer,
        Self::TestingStorageServer,
        Self::TransactionLog,
        Self::SharedTransactionLog,
        Self::CommitProxy,
        Self::GrvProxy,
        Self::Master,
        Self::Resolver,
        Self::ClusterController,
        Self::Tester,
        Self::LogRouter,
        Self::DataDistributor,
        Self::Ratekeeper,
        Self::BlobManager,
        Self::BlobWorker,
        Self::BlobMigrator,
        Self::StorageCache,
        Self::Coordinator,
        Self::Backup,
        Self::EncryptKeyProxy,
        Self::ConsistencyScan,
    ];

    pub fn called(name: &str) -> Result<Self, Fault> {
        Self::ALL
            .into_iter()
            .find(|role| role.name() == name)
            .ok_or_else(|| Fault::violated("a role has a known name"))
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Worker => "Worker",
            Self::StorageServer => "StorageServer",
            Self::TestingStorageServer => "TestingStorageServer",
            Self::TransactionLog => "TLog",
            Self::SharedTransactionLog => "SharedTLog",
            Self::CommitProxy => "CommitProxyServer",
            Self::GrvProxy => "GrvProxyServer",
            Self::Master => "MasterServer",
            Self::Resolver => "Resolver",
            Self::ClusterController => "ClusterController",
            Self::Tester => "Tester",
            Self::LogRouter => "LogRouter",
            Self::DataDistributor => "DataDistributor",
            Self::Ratekeeper => "Ratekeeper",
            Self::BlobManager => "BlobManager",
            Self::BlobWorker => "BlobWorker",
            Self::BlobMigrator => "BlobMigrator",
            Self::StorageCache => "StorageCache",
            Self::Coordinator => "Coordinator",
            Self::Backup => "Backup",
            Self::EncryptKeyProxy => "EncryptKeyProxy",
            Self::ConsistencyScan => "ConsistencyScan",
        }
    }

    fn failure(self) -> &'static CStr {
        match self {
            Self::Worker => c"WorkerFailed",
            Self::StorageServer => c"StorageServerFailed",
            Self::TestingStorageServer => c"TestingStorageServerFailed",
            Self::TransactionLog => c"TLogFailed",
            Self::SharedTransactionLog => c"SharedTLogFailed",
            Self::CommitProxy => c"CommitProxyServerFailed",
            Self::GrvProxy => c"GrvProxyServerFailed",
            Self::Master => c"MasterServerFailed",
            Self::Resolver => c"ResolverFailed",
            Self::ClusterController => c"ClusterControllerFailed",
            Self::Tester => c"TesterFailed",
            Self::LogRouter => c"LogRouterFailed",
            Self::DataDistributor => c"DataDistributorFailed",
            Self::Ratekeeper => c"RatekeeperFailed",
            Self::BlobManager => c"BlobManagerFailed",
            Self::BlobWorker => c"BlobWorkerFailed",
            Self::BlobMigrator => c"BlobMigratorFailed",
            Self::StorageCache => c"StorageCacheFailed",
            Self::Coordinator => c"CoordinatorFailed",
            Self::Backup => c"BackupFailed",
            Self::EncryptKeyProxy => c"EncryptKeyProxyFailed",
            Self::ConsistencyScan => c"ConsistencyScanFailed",
        }
    }
}

pub struct Trait {
    pub name: CString,
    pub value: Value,
}

pub struct Beginning {
    pub role: Role,
    pub id: Uid,
    pub worker: Uid,
    pub origination: String,
    pub traits: Vec<Trait>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Departure {
    Expected,
    Unexpected,
}

pub struct Ending {
    pub role: Role,
    pub id: Uid,
    pub reason: String,
    pub departure: Departure,
    pub fault: Option<Fault>,
}

#[derive(Default)]
pub struct Roster(BTreeSet<Member>);

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Member {
    role: &'static str,
    id: String,
}

impl Member {
    fn new(role: Role, id: Uid) -> Self {
        Self {
            role: role.name(),
            id: id.abbreviated(),
        }
    }
}

impl Roster {
    pub fn begin(&mut self, host: &impl Host, beginning: Beginning) {
        let Beginning { role, id, .. } = beginning;
        let announced = role_event(id)
            .detail(c"As", role.name())
            .detail(c"Transition", "Begin")
            .detail(c"Origination", beginning.origination)
            .detail(c"OnWorker", beginning.worker.abbreviated());
        let described = beginning
            .traits
            .into_iter()
            .fold(announced, |event, Trait { name, value }| {
                event.detail(name, value)
            });
        host.report(described.tracked(topic(id)));
        self.0.insert(Member::new(role, id));
    }

    pub fn end(&mut self, host: &impl Host, ending: Ending) {
        let Ending {
            role, id, fault, ..
        } = ending;
        let because = |event: Event| Event { fault, ..event };
        host.report(
            because(role_event(id))
                .detail(c"Transition", "End")
                .detail(c"As", role.name())
                .detail(c"Reason", ending.reason.clone())
                .tracked(topic(id)),
        );
        match ending.departure {
            Departure::Expected => {}
            Departure::Unexpected => host.report(
                because(Event::error(role.failure()))
                    .by(reporter(id))
                    .detail(c"Reason", ending.reason),
            ),
        }
        self.0.remove(&Member::new(role, id));
    }

    pub fn names(&self) -> String {
        self.listed(|member| member.role.to_owned())
    }

    pub fn names_with_ids(&self) -> String {
        self.listed(|member| format!("{}:{}", member.role, member.id))
    }

    fn listed(&self, describe: impl Fn(&Member) -> String) -> String {
        self.0.iter().map(describe).collect::<Vec<_>>().join(",")
    }
}

fn reporter(id: Uid) -> Reporter {
    Reporter::Entity([id.first, id.second])
}

fn role_event(id: Uid) -> Event {
    Event::info(c"Role").by(reporter(id))
}

fn topic(id: Uid) -> String {
    format!("{}.Role", id.abbreviated())
}
