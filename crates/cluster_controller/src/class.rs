#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Fitness {
    Best,
    Good,
    Unset,
    Okay,
    Worst,
    Excluded,
    Never,
}

impl Fitness {
    pub const ALL: [Self; 7] = [
        Self::Best,
        Self::Good,
        Self::Unset,
        Self::Okay,
        Self::Worst,
        Self::Excluded,
        Self::Never,
    ];
}

impl From<i32> for Fitness {
    fn from(code: i32) -> Self {
        let index = usize::try_from(code).ok();
        index
            .and_then(|index| Self::ALL.get(index).copied())
            .unwrap_or(Self::Never)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcessClass {
    Unset,
    Storage,
    Transaction,
    Resolution,
    Tester,
    CommitProxy,
    Master,
    Stateless,
    Log,
    ClusterController,
    LogRouter,
    FastRestore,
    DataDistributor,
    Coordinator,
    Ratekeeper,
    StorageCache,
    Backup,
    GrvProxy,
    BlobManager,
    BlobWorker,
    EncryptKeyProxy,
    ConsistencyScan,
    BlobMigrator,
    SimulatedHttpServer,
    Invalid,
}

impl ProcessClass {
    const ALL: [Self; 24] = [
        Self::Unset,
        Self::Storage,
        Self::Transaction,
        Self::Resolution,
        Self::Tester,
        Self::CommitProxy,
        Self::Master,
        Self::Stateless,
        Self::Log,
        Self::ClusterController,
        Self::LogRouter,
        Self::FastRestore,
        Self::DataDistributor,
        Self::Coordinator,
        Self::Ratekeeper,
        Self::StorageCache,
        Self::Backup,
        Self::GrvProxy,
        Self::BlobManager,
        Self::BlobWorker,
        Self::EncryptKeyProxy,
        Self::ConsistencyScan,
        Self::BlobMigrator,
        Self::SimulatedHttpServer,
    ];

    pub fn fitness(self, role: Role) -> Fitness {
        match role {
            Role::Storage => self.storage_fitness(),
            Role::Log => self.log_fitness(),
            Role::Backup => self.backup_fitness(),
            Role::ClusterController => self.controller_fitness(),
            Role::BlobMigrator => self.migrator_fitness(),
            Role::BlobWorker => self.only(Self::BlobWorker),
            Role::StorageCache => self.only(Self::StorageCache),
            Role::Unrecruited => Fitness::Never,
            Role::CommitProxy => self.transaction_fitness(Self::CommitProxy),
            Role::GrvProxy => self.transaction_fitness(Self::GrvProxy),
            Role::Master => self.transaction_fitness(Self::Master),
            Role::Resolver => self.transaction_fitness(Self::Resolution),
            Role::LogRouter => self.transaction_fitness(Self::LogRouter),
            Role::DataDistributor => self.singleton_fitness(Self::DataDistributor),
            Role::Ratekeeper => self.singleton_fitness(Self::Ratekeeper),
            Role::ConsistencyScan => self.singleton_fitness(Self::ConsistencyScan),
            Role::BlobManager => self.singleton_fitness(Self::BlobManager),
            Role::EncryptKeyProxy => self.singleton_fitness(Self::EncryptKeyProxy),
        }
    }

    fn storage_fitness(self) -> Fitness {
        match self {
            Self::Storage => Fitness::Best,
            Self::Unset => Fitness::Unset,
            Self::Transaction | Self::Log => Fitness::Worst,
            _ => Fitness::Never,
        }
    }

    fn log_fitness(self) -> Fitness {
        match self {
            Self::Log => Fitness::Best,
            Self::Transaction => Fitness::Good,
            Self::Unset => Fitness::Unset,
            Self::Storage => Fitness::Worst,
            _ => Fitness::Never,
        }
    }

    fn backup_fitness(self) -> Fitness {
        match self {
            Self::Backup => Fitness::Best,
            Self::Stateless | Self::LogRouter => Fitness::Good,
            Self::Unset => Fitness::Unset,
            Self::Transaction => Fitness::Okay,
            Self::Coordinator | Self::Master | Self::Tester | Self::BlobWorker => Fitness::Never,
            _ => Fitness::Worst,
        }
    }

    fn controller_fitness(self) -> Fitness {
        match self {
            Self::ClusterController => Fitness::Best,
            Self::Master
            | Self::Resolution
            | Self::Transaction
            | Self::CommitProxy
            | Self::GrvProxy
            | Self::LogRouter => Fitness::Okay,
            _ => self.stateless_fitness(),
        }
    }

    fn migrator_fitness(self) -> Fitness {
        match self {
            Self::Stateless => Fitness::Good,
            Self::Master | Self::BlobWorker => Fitness::Okay,
            _ => Fitness::Never,
        }
    }

    fn transaction_fitness(self, dedicated: Self) -> Fitness {
        match self {
            _ if self == dedicated => Fitness::Best,
            Self::Transaction => Fitness::Okay,
            _ => self.stateless_fitness(),
        }
    }

    fn singleton_fitness(self, dedicated: Self) -> Fitness {
        match self {
            _ if self == dedicated => Fitness::Best,
            Self::Master => Fitness::Okay,
            _ => self.stateless_fitness(),
        }
    }

    fn stateless_fitness(self) -> Fitness {
        match self {
            Self::Stateless => Fitness::Good,
            Self::Unset => Fitness::Unset,
            Self::Coordinator | Self::Tester | Self::StorageCache | Self::BlobWorker => {
                Fitness::Never
            }
            _ => Fitness::Worst,
        }
    }

    fn only(self, dedicated: Self) -> Fitness {
        match self {
            _ if self == dedicated => Fitness::Best,
            _ => Fitness::Never,
        }
    }
}

impl From<i32> for ProcessClass {
    fn from(code: i32) -> Self {
        let index = usize::try_from(code).ok();
        index
            .and_then(|index| Self::ALL.get(index).copied())
            .unwrap_or(Self::Invalid)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Storage,
    Log,
    CommitProxy,
    GrvProxy,
    Master,
    Resolver,
    LogRouter,
    ClusterController,
    DataDistributor,
    Ratekeeper,
    ConsistencyScan,
    BlobManager,
    BlobWorker,
    BlobMigrator,
    StorageCache,
    Backup,
    EncryptKeyProxy,
    Unrecruited,
}

impl Role {
    const ALL: [Self; 17] = [
        Self::Storage,
        Self::Log,
        Self::CommitProxy,
        Self::GrvProxy,
        Self::Master,
        Self::Resolver,
        Self::LogRouter,
        Self::ClusterController,
        Self::DataDistributor,
        Self::Ratekeeper,
        Self::ConsistencyScan,
        Self::BlobManager,
        Self::BlobWorker,
        Self::BlobMigrator,
        Self::StorageCache,
        Self::Backup,
        Self::EncryptKeyProxy,
    ];
}

impl From<i32> for Role {
    fn from(code: i32) -> Self {
        let index = usize::try_from(code).ok();
        index
            .and_then(|index| Self::ALL.get(index).copied())
            .unwrap_or(Self::Unrecruited)
    }
}
