use crustacean_options::{Argument, Spelling};

use crate::tool::program::{Action, BackupAction, ReplicaAction};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Choice {
    Version,
    BuildFlags,
    Help,
    DeveloperHelp,
    Quiet,
    Crash,
    Knob,
    Locality,
    Memory,
    VirtualMemory,
    Trace,
    TraceDirectory,
    TraceFormat,
    TraceGroup,
    ClusterFile,
    SourceCluster,
    DestinationCluster,
    Tag,
    Wait,
    KeepRunning,
    DryRun,
    Force,
    Json,
    ErrorLimit,
    Container,
    Proxy,
    BlobCredentials,
    BaseUrl,
    PartitionedLogs,
    Interval,
    FirstInterval,
    ActiveInterval,
    ExpectedJob,
    Keys,
    KeysFile,
    KeysFilter,
    Incremental,
    EncryptionKeyFile,
    EncryptFiles,
    DeleteData,
    LeastCleanupSeconds,
    RestorableAfterVersion,
    RestorableAfterTime,
    LeastRestorableDays,
    ExpireBeforeVersion,
    ExpireBeforeTime,
    ExpireBeforeDays,
    Deep,
    Timestamps,
    DumpBegin,
    DumpEnd,
    RestoreContainer,
    RestoreDestination,
    RestoreOrigin,
    RestoreTime,
    RestoreVersion,
    BeginVersion,
    SnapshotVersion,
    AddedPrefix,
    RemovedPrefix,
    UserData,
    SystemData,
    InconsistentSnapshot,
    StopSourceLogs,
    DestinationOnly,
    TlsPlugin,
    TlsCertificates,
    TlsKey,
    TlsPeers,
    TlsPassword,
    TlsAuthorities,
    FileType,
    InputFile,
    ListOnly,
    ValidateFilters,
    KeyPrefix,
    FiltersFile,
    HexPrefix,
    FilterBegin,
    FilterEnd,
    EndVersion,
    Save,
}

type Group = &'static [Spelling<Choice>];

const fn flag(choice: Choice, text: &'static str) -> Spelling<Choice> {
    Spelling {
        choice,
        text,
        argument: Argument::None,
    }
}

const fn value(choice: Choice, text: &'static str) -> Spelling<Choice> {
    Spelling {
        choice,
        text,
        argument: Argument::Separate,
    }
}

const HELP: Group = &[
    flag(Choice::Help, "-?"),
    flag(Choice::Help, "-h"),
    flag(Choice::Help, "--help"),
];
const VERSION: Group = &[
    flag(Choice::Version, "-v"),
    flag(Choice::Version, "--version"),
];
const BUILD: Group = &[flag(Choice::BuildFlags, "--build-flags")];
const TLS: Group = &[
    value(Choice::TlsPlugin, "--tls-plugin"),
    value(Choice::TlsCertificates, "--tls-certificate-file"),
    value(Choice::TlsKey, "--tls-key-file"),
    value(Choice::TlsPeers, "--tls-verify-peers"),
    value(Choice::TlsPassword, "--tls-password"),
    value(Choice::TlsAuthorities, "--tls-ca-file"),
];
const LOGGING: Group = &[
    flag(Choice::Quiet, "-q"),
    flag(Choice::Quiet, "--quiet"),
    flag(Choice::Trace, "--log"),
    value(Choice::TraceDirectory, "--logdir"),
    value(Choice::TraceGroup, "--loggroup"),
];
const RUNNING: Group = &[
    flag(Choice::DeveloperHelp, "--dev-help"),
    flag(Choice::Crash, "--crash"),
    value(Choice::Memory, "-m"),
    value(Choice::Memory, "--memory"),
    value(Choice::VirtualMemory, "--memory-vsize"),
    value(Choice::Knob, "--knob-"),
];
const FORMAT: Group = &[value(Choice::TraceFormat, "--trace-format")];
const LOCALITY: Group = &[value(Choice::Locality, "--locality-")];
const CLUSTER: Group = &[
    value(Choice::ClusterFile, "-C"),
    value(Choice::ClusterFile, "--cluster-file"),
];
const CLUSTERS: Group = &[
    value(Choice::SourceCluster, "-s"),
    value(Choice::SourceCluster, "--source"),
    value(Choice::DestinationCluster, "-d"),
    value(Choice::DestinationCluster, "--destination"),
];
const TAG: Group = &[value(Choice::Tag, "-t"), value(Choice::Tag, "--tagname")];
const WAITING: Group = &[
    flag(Choice::Wait, "-w"),
    flag(Choice::Wait, "--waitfordone"),
];
const KEEPING: Group = &[
    flag(Choice::KeepRunning, "-z"),
    flag(Choice::KeepRunning, "--no-stop-when-done"),
];
const REHEARSING: Group = &[flag(Choice::DryRun, "-n"), flag(Choice::DryRun, "--dryrun")];
const ERRORS: Group = &[
    value(Choice::ErrorLimit, "-e"),
    value(Choice::ErrorLimit, "--errorlimit"),
];
const JSON: Group = &[flag(Choice::Json, "--json")];
const FORCING: Group = &[flag(Choice::Force, "-f")];
const STORAGE: Group = &[
    value(Choice::Proxy, "--proxy"),
    value(Choice::BlobCredentials, "--blob-credentials"),
];
const CONTAINER: Group = &[
    value(Choice::Container, "-d"),
    value(Choice::Container, "--destcontainer"),
];
const INTERVAL: Group = &[
    value(Choice::Interval, "-s"),
    value(Choice::Interval, "--snapshot-interval"),
];
const KEYS: Group = &[
    value(Choice::Keys, "-k"),
    value(Choice::Keys, "--keys"),
    value(Choice::KeysFile, "--keys-file"),
];
const CONTENTS: Group = &[
    flag(Choice::Incremental, "--incremental"),
    value(Choice::EncryptionKeyFile, "--encryption-key-file"),
];
const STARTING: Group = &[
    flag(Choice::PartitionedLogs, "--partitioned-log-experimental"),
    value(Choice::FirstInterval, "--initial-snapshot-interval"),
    value(Choice::EncryptFiles, "--encrypt-files"),
];
const MODIFYING: Group = &[
    value(Choice::ExpectedJob, "--verify-uid"),
    value(Choice::ActiveInterval, "--active-snapshot-interval"),
];
const CLEANING: Group = &[
    flag(Choice::DeleteData, "--delete-data"),
    value(Choice::LeastCleanupSeconds, "--min-cleanup-seconds"),
];
const EXPIRING: Group = &[
    flag(Choice::Force, "--force"),
    value(Choice::RestorableAfterVersion, "--restorable-after-version"),
    value(Choice::RestorableAfterTime, "--restorable-after-timestamp"),
    value(Choice::LeastRestorableDays, "--min-restorable-days"),
    value(Choice::ExpireBeforeVersion, "--expire-before-version"),
    value(Choice::ExpireBeforeTime, "--expire-before-timestamp"),
    value(Choice::ExpireBeforeDays, "--delete-before-days"),
];
const DESCRIBING: Group = &[
    flag(Choice::Deep, "--deep"),
    flag(Choice::Timestamps, "--version-timestamps"),
];
const DUMPING: Group = &[
    value(Choice::DumpBegin, "--begin"),
    value(Choice::DumpEnd, "--end"),
];
const LISTING: Group = &[
    value(Choice::BaseUrl, "-b"),
    value(Choice::BaseUrl, "--base-url"),
];
const QUERYING: Group = &[
    value(Choice::RestoreTime, "--query-restore-timestamp"),
    value(Choice::RestoreVersion, "-qrv"),
    value(Choice::RestoreVersion, "--query-restore-version"),
    value(Choice::SnapshotVersion, "--query-restore-snapshot-version"),
    value(Choice::KeysFilter, "-k"),
    value(Choice::KeysFilter, "--keys"),
];
const RESTORING: Group = &[
    value(Choice::RestoreDestination, "--dest-cluster-file"),
    value(Choice::RestoreOrigin, "--orig-cluster-file"),
    value(Choice::RestoreTime, "--timestamp"),
    value(Choice::RestoreContainer, "-r"),
    value(Choice::AddedPrefix, "--add-prefix"),
    value(Choice::RemovedPrefix, "--remove-prefix"),
    flag(Choice::UserData, "--user-data"),
    flag(Choice::SystemData, "--system-metadata"),
    value(Choice::RestoreVersion, "-v"),
    value(Choice::RestoreVersion, "--version"),
    value(Choice::BeginVersion, "--begin-version"),
    flag(Choice::InconsistentSnapshot, "--inconsistent-snapshot-only"),
];
const LEAVING: Group = &[
    flag(Choice::StopSourceLogs, "--cleanup"),
    flag(Choice::DestinationOnly, "--dstonly"),
];

const FILES: Group = &[
    value(Choice::Container, "-r"),
    value(Choice::Container, "--container"),
    value(Choice::FileType, "-t"),
    value(Choice::FileType, "--file-type"),
    value(Choice::BeginVersion, "-b"),
    value(Choice::BeginVersion, "--begin"),
    flag(Choice::Crash, "--crash"),
    value(Choice::EndVersion, "-e"),
    value(Choice::EndVersion, "--end"),
    flag(Choice::Trace, "--log"),
    value(Choice::TraceDirectory, "--logdir"),
    value(Choice::TraceGroup, "--loggroup"),
    value(Choice::InputFile, "-i"),
    value(Choice::InputFile, "--input"),
    value(Choice::BlobCredentials, "--blob-credentials"),
    flag(Choice::ListOnly, "--list-only"),
    flag(Choice::ValidateFilters, "--validate-filters"),
    value(Choice::KeyPrefix, "-k"),
    value(Choice::FiltersFile, "--filters"),
    value(Choice::HexPrefix, "--hex-prefix"),
    value(Choice::FilterBegin, "--begin-version-filter"),
    value(Choice::FilterEnd, "--end-version-filter"),
    value(Choice::Knob, "--knob-"),
    flag(Choice::Save, "-s"),
    flag(Choice::Save, "--save"),
];

pub fn file_spellings() -> impl Iterator<Item = Spelling<Choice>> {
    let groups = [FILES, FORMAT, TLS, BUILD, HELP];
    groups.into_iter().flatten().copied()
}

impl Action {
    pub fn spellings(self) -> impl Iterator<Item = Spelling<Choice>> {
        let shared: &[Group] = match self {
            Self::None => &[HELP, VERSION, BUILD],
            Self::Backup(BackupAction::Tags) => &[TLS, LOGGING],
            _ => &[HELP, TLS, LOGGING, RUNNING],
        };
        let shared = shared.iter().chain(self.groups());
        shared.flat_map(|group| group.iter()).copied()
    }

    fn groups(self) -> &'static [Group] {
        match self {
            Self::None => &[],
            Self::RunBackupAgent => &[VERSION, BUILD, FORMAT, LOCALITY, CLUSTER, STORAGE],
            Self::RunReplicaAgent => &[VERSION, BUILD, FORMAT, LOCALITY, CLUSTERS],
            Self::Backup(action) => action.groups(),
            Self::Restore(_) | Self::RestoreInParallel(_) => &[
                FORMAT, STORAGE, TAG, KEYS, WAITING, REHEARSING, FORCING, CONTENTS, RESTORING,
            ],
            Self::Replica(action) => action.groups(),
        }
    }
}

impl BackupAction {
    fn groups(self) -> &'static [Group] {
        match self {
            Self::Start => &[
                FORMAT, CLUSTER, STORAGE, CONTAINER, TAG, WAITING, KEEPING, REHEARSING, INTERVAL,
                KEYS, CONTENTS, STARTING,
            ],
            Self::Modify => &[CLUSTER, STORAGE, CONTAINER, TAG, INTERVAL, MODIFYING],
            Self::Status => &[FORMAT, CLUSTER, TAG, ERRORS, JSON],
            Self::Abort => &[FORMAT, CLUSTER, TAG],
            Self::Wait => &[FORMAT, CLUSTER, TAG, KEEPING],
            Self::Discontinue => &[FORMAT, CLUSTER, TAG, WAITING],
            Self::Expire => &[FORMAT, CLUSTER, STORAGE, CONTAINER, FORCING, EXPIRING],
            Self::Delete => &[FORMAT, STORAGE, CONTAINER],
            Self::Describe => &[FORMAT, CLUSTER, STORAGE, CONTAINER, JSON, DESCRIBING],
            Self::List => &[FORMAT, STORAGE, LISTING],
            Self::Query => &[FORMAT, VERSION, STORAGE, CONTAINER, QUERYING],
            Self::Dump => &[CLUSTER, STORAGE, CONTAINER, DUMPING],
            Self::Cleanup => &[FORMAT, CLUSTER, CLEANING],
            Self::Pause | Self::Resume | Self::Tags => &[FORMAT, CLUSTER],
        }
    }
}

impl ReplicaAction {
    fn groups(self) -> &'static [Group] {
        match self {
            Self::Start => &[FORMAT, CLUSTERS, TAG, KEYS],
            Self::Status => &[FORMAT, CLUSTERS, TAG, ERRORS],
            Self::Switch => &[FORMAT, CLUSTERS, TAG, FORCING],
            Self::Abort => &[FORMAT, CLUSTERS, TAG, LEAVING],
            Self::Pause | Self::Resume => &[FORMAT, CLUSTERS],
        }
    }
}
