use bytes::Bytes;
use crustacean_core::key::KeyRange;

const FIRST_API: i32 = 630;
const FULL_API: i32 = 700;
const PROFILING_DEPRECATED: i32 = 720;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Shelf {
    ActorLineage,
    ActorProfiler,
    ClusterFilePath,
    ClusterId,
    Configuration,
    ConnectionString,
    ErrorMessage,
    GlobalConfiguration,
    Management,
    Metrics,
    Tracing = 11,
    Transaction,
    Status,
    WorkerInterfaces = 15,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Book {
    ErrorMessage,
    Options,
    ExcludedServers,
    FailedServers,
    ExcludedLocalities,
    FailedLocalities,
    ExclusionInProgress,
    ProcessClass,
    ProcessClassSource,
    Lock,
    ConsistencyCheck,
    GlobalConfiguration,
    Tracing,
    Coordinators,
    AutomaticCoordinators,
    LeastCommitVersion,
    VersionEpoch,
    Profiling,
    Maintenance,
    DataDistribution,
    ActorLineage,
    ActorProfiler,
    ConflictingKeys,
    ReadConflicts,
    WriteConflicts,
    ShardMetrics,
    HealthMetrics,
    WorkerInterfaces,
    Status,
    ClusterFilePath,
    ConnectionString,
    ClusterId,
    Tenants,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Access {
    ReadOnly,
    ReadWrite,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Extent {
    Key(&'static str),
    Directory(&'static str),
    Map(&'static str),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Entry {
    book: Book,
    shelf: Shelf,
    access: Access,
    extent: Extent,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Registration {
    pub book: Book,
    pub shelf: Shelf,
    pub access: Access,
    pub keys: KeyRange,
}

impl Shelf {
    fn root(self) -> &'static str {
        match self {
            Self::ActorLineage => "actor_lineage/",
            Self::ActorProfiler => "actor_profiler_conf/",
            Self::ClusterFilePath => "cluster_file_path",
            Self::ClusterId => "cluster_id",
            Self::Configuration => "configuration/",
            Self::ConnectionString => "connection_string",
            Self::ErrorMessage => "error_message",
            Self::GlobalConfiguration => "global_config/",
            Self::Management => "management/",
            Self::Metrics => "metrics/",
            Self::Tracing => "tracing/",
            Self::Transaction => "transaction/",
            Self::Status => "status/json",
            Self::WorkerInterfaces => "worker_interfaces/",
        }
    }

    fn key(self, name: &str) -> Bytes {
        [b"\xff\xff/", self.root().as_bytes(), name.as_bytes()]
            .concat()
            .into()
    }
}

impl From<&Entry> for Registration {
    fn from(entry: &Entry) -> Self {
        let Entry {
            book,
            shelf,
            access,
            extent,
        } = *entry;
        let keys = match extent {
            Extent::Key(name) => KeyRange::single(shelf.key(name)),
            Extent::Directory(name) => KeyRange::starting_with(shelf.key(name)),
            Extent::Map(name) => {
                let begin = shelf.key(name);
                KeyRange::starting_with(begin.clone())
                    .until(&[&begin[..], b"\xff\xff"].concat().into())
            }
        };
        Self {
            book,
            shelf,
            access,
            keys,
        }
    }
}

const fn read_only(book: Book, shelf: Shelf, extent: Extent) -> Entry {
    Entry {
        book,
        shelf,
        access: Access::ReadOnly,
        extent,
    }
}

const fn writable(book: Book, shelf: Shelf, extent: Extent) -> Entry {
    Entry {
        book,
        shelf,
        access: Access::ReadWrite,
        extent,
    }
}

const FULL: &[Entry] = &[
    read_only(Book::ErrorMessage, Shelf::ErrorMessage, Extent::Key("")),
    writable(
        Book::Options,
        Shelf::Management,
        Extent::Directory("options/"),
    ),
    writable(
        Book::ExcludedServers,
        Shelf::Management,
        Extent::Directory("excluded/"),
    ),
    writable(
        Book::FailedServers,
        Shelf::Management,
        Extent::Directory("failed/"),
    ),
    writable(
        Book::ExcludedLocalities,
        Shelf::Management,
        Extent::Directory("excluded_locality/"),
    ),
    writable(
        Book::FailedLocalities,
        Shelf::Management,
        Extent::Directory("failed_locality/"),
    ),
    read_only(
        Book::ExclusionInProgress,
        Shelf::Management,
        Extent::Directory("in_progress_exclusion/"),
    ),
    writable(
        Book::ProcessClass,
        Shelf::Configuration,
        Extent::Directory("process/class_type/"),
    ),
    read_only(
        Book::ProcessClassSource,
        Shelf::Configuration,
        Extent::Directory("process/class_source/"),
    ),
    writable(Book::Lock, Shelf::Management, Extent::Key("db_locked")),
    writable(
        Book::ConsistencyCheck,
        Shelf::Management,
        Extent::Key("consistency_check_suspended"),
    ),
    writable(
        Book::GlobalConfiguration,
        Shelf::GlobalConfiguration,
        Extent::Directory(""),
    ),
    writable(Book::Tracing, Shelf::Tracing, Extent::Directory("")),
    writable(
        Book::Coordinators,
        Shelf::Configuration,
        Extent::Directory("coordinators/"),
    ),
    read_only(
        Book::AutomaticCoordinators,
        Shelf::Management,
        Extent::Key("auto_coordinators"),
    ),
    writable(
        Book::LeastCommitVersion,
        Shelf::Management,
        Extent::Key("min_required_commit_version"),
    ),
    writable(
        Book::VersionEpoch,
        Shelf::Management,
        Extent::Key("version_epoch"),
    ),
    writable(
        Book::Maintenance,
        Shelf::Management,
        Extent::Directory("maintenance/"),
    ),
    writable(
        Book::DataDistribution,
        Shelf::Management,
        Extent::Directory("data_distribution/"),
    ),
    read_only(
        Book::ActorLineage,
        Shelf::ActorLineage,
        Extent::Directory(""),
    ),
    writable(
        Book::ActorProfiler,
        Shelf::ActorProfiler,
        Extent::Directory(""),
    ),
];

const PROFILING: &[Entry] = &[writable(
    Book::Profiling,
    Shelf::Management,
    Extent::Directory("profiling/"),
)];

const FIRST: &[Entry] = &[
    read_only(
        Book::ConflictingKeys,
        Shelf::Transaction,
        Extent::Map("conflicting_keys/"),
    ),
    read_only(
        Book::ReadConflicts,
        Shelf::Transaction,
        Extent::Map("read_conflict_range/"),
    ),
    read_only(
        Book::WriteConflicts,
        Shelf::Transaction,
        Extent::Map("write_conflict_range/"),
    ),
    read_only(
        Book::ShardMetrics,
        Shelf::Metrics,
        Extent::Map("data_distribution_stats/"),
    ),
    read_only(
        Book::HealthMetrics,
        Shelf::Metrics,
        Extent::Directory("health/"),
    ),
    read_only(
        Book::WorkerInterfaces,
        Shelf::WorkerInterfaces,
        Extent::Directory(""),
    ),
    read_only(Book::Status, Shelf::Status, Extent::Key("")),
    read_only(
        Book::ClusterFilePath,
        Shelf::ClusterFilePath,
        Extent::Key(""),
    ),
    read_only(
        Book::ConnectionString,
        Shelf::ConnectionString,
        Extent::Key(""),
    ),
    read_only(Book::ClusterId, Shelf::ClusterId, Extent::Key("")),
    writable(
        Book::Tenants,
        Shelf::Management,
        Extent::Directory("tenant/"),
    ),
];

pub fn registrations(api_version: i32) -> impl Iterator<Item = Registration> {
    [
        (FULL, FULL_API..i32::MAX),
        (PROFILING, FULL_API..PROFILING_DEPRECATED),
        (FIRST, FIRST_API..i32::MAX),
    ]
    .into_iter()
    .filter(move |(_, versions)| versions.contains(&api_version))
    .flat_map(|(entries, _)| entries)
    .map(Registration::from)
}
