use std::str::FromStr;

use crustacean_wire::interface::worker::ProcessClass;

const COMMAND_LINE: i16 = 0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i16)]
pub enum Class {
    Invalid = -1,
    Unset = 0,
    Storage = 1,
    Transaction = 2,
    Resolution = 3,
    Tester = 4,
    CommitProxy = 5,
    Master = 6,
    Stateless = 7,
    Log = 8,
    ClusterController = 9,
    LogRouter = 10,
    FastRestore = 11,
    DataDistributor = 12,
    Coordinator = 13,
    Ratekeeper = 14,
    StorageCache = 15,
    Backup = 16,
    GrvProxy = 17,
    BlobManager = 18,
    BlobWorker = 19,
    EncryptKeyProxy = 20,
    ConsistencyScan = 21,
    BlobMigrator = 22,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Candidacy {
    Never,
    Prompt,
    Late,
    LastResort,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnknownClass;

impl Class {
    const NAMED: [(Self, &'static str); 24] = [
        (Self::Unset, "unset"),
        (Self::Storage, "storage"),
        (Self::Transaction, "transaction"),
        (Self::Resolution, "resolution"),
        (Self::Tester, "test"),
        (Self::CommitProxy, "commit_proxy"),
        (Self::CommitProxy, "proxy"),
        (Self::Master, "master"),
        (Self::Stateless, "stateless"),
        (Self::Log, "log"),
        (Self::ClusterController, "cluster_controller"),
        (Self::LogRouter, "router"),
        (Self::FastRestore, "fast_restore"),
        (Self::DataDistributor, "data_distributor"),
        (Self::Coordinator, "coordinator"),
        (Self::Ratekeeper, "ratekeeper"),
        (Self::StorageCache, "storage_cache"),
        (Self::Backup, "backup"),
        (Self::GrvProxy, "grv_proxy"),
        (Self::BlobManager, "blob_manager"),
        (Self::BlobWorker, "blob_worker"),
        (Self::EncryptKeyProxy, "encrypt_key_proxy"),
        (Self::ConsistencyScan, "consistency_scan"),
        (Self::BlobMigrator, "blob_migrator"),
    ];

    pub fn coded(code: i16) -> Self {
        let mut known = Self::NAMED.iter().map(|(class, _)| *class);
        known
            .find(|class| *class as i16 == code)
            .unwrap_or(Self::Invalid)
    }

    pub fn name(self) -> &'static str {
        let named = Self::NAMED.iter().find(|(class, _)| *class == self);
        named.map_or("invalid", |(_, name)| *name)
    }

    pub fn candidacy(self) -> Candidacy {
        match self {
            Self::Coordinator | Self::Tester | Self::StorageCache | Self::BlobWorker => {
                Candidacy::Never
            }
            Self::ClusterController | Self::Stateless | Self::Unset => Candidacy::Prompt,
            Self::Master
            | Self::Resolution
            | Self::Transaction
            | Self::CommitProxy
            | Self::GrvProxy
            | Self::LogRouter => Candidacy::Late,
            _ => Candidacy::LastResort,
        }
    }

    pub fn chosen(self) -> ProcessClass {
        ProcessClass {
            class: self as i16,
            source: COMMAND_LINE,
        }
    }
}

impl FromStr for Class {
    type Err = UnknownClass;

    fn from_str(text: &str) -> Result<Self, UnknownClass> {
        let named = Self::NAMED.iter().find(|(_, name)| *name == text);
        named.map(|(class, _)| *class).ok_or(UnknownClass)
    }
}
