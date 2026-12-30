use std::str::FromStr;

use crustacean_launch::{
    role::Role,
    settings::{Settings, Step, Topic},
};

use crustacean_worker::engine::Engine;

use crate::class::Class;

pub const PLAYABLE: [Class; 14] = [
    Class::Resolution,
    Class::Master,
    Class::CommitProxy,
    Class::GrvProxy,
    Class::Ratekeeper,
    Class::ConsistencyScan,
    Class::EncryptKeyProxy,
    Class::Backup,
    Class::BlobWorker,
    Class::BlobManager,
    Class::FastRestore,
    Class::Coordinator,
    Class::Log,
    Class::Transaction,
];

const ELSEWHERE: &str = "--elsewhere";
const UNPROVEN_STORAGE: &str = "--unproven-storage";
const UNPROVEN_DISTRIBUTOR: &str = "--unproven-distributor";
const UNPROVEN_CONTROLLER: &str = "--unproven-controller";

type Alternatives = &'static [Class];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Suitability {
    Suitable,
    Unplayable,
    Lonely(Alternatives),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StorageTrial {
    #[default]
    Refused,
    Redwood,
    MemoryToo,
}

impl StorageTrial {
    pub fn plays(self, kind: Engine) -> bool {
        matches!(
            (self, kind),
            (Self::Redwood | Self::MemoryToo, Engine::Redwood) | (Self::MemoryToo, Engine::Memory)
        )
    }

    pub fn notice(self) -> Option<&'static str> {
        match self {
            Self::Refused => None,
            Self::Redwood | Self::MemoryToo => Some(
                "WARNING: this process stores data on trial. Use it only for data you can lose. It \
                 needs a database with `configure ssd-redwood-1' and refuses any other engine; the \
                 default engine of a new database, ssd, is one of those. It does not serve \
                 encryption at rest.\n",
            ),
        }
    }
}

impl FromStr for StorageTrial {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        match text {
            "redwood" => Ok(Self::Redwood),
            "memory" => Ok(Self::MemoryToo),
            _ => Err(format!("{UNPROVEN_STORAGE} takes `redwood', not `{text}'")),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DistributorTrial {
    #[default]
    Refused,
    Moving,
}

impl DistributorTrial {
    pub fn notice(self) -> Option<&'static str> {
        match self {
            Self::Refused => None,
            Self::Moving => Some(
                "WARNING: this process distributes data on trial. Use it only for data you can \
                 lose. It moves shards between storage servers, hires and dismisses these, and \
                 audits storage.\n",
            ),
        }
    }
}

impl FromStr for DistributorTrial {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        match text {
            "move" => Ok(Self::Moving),
            _ => Err(format!("{UNPROVEN_DISTRIBUTOR} takes `move', not `{text}'")),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ControllerTrial {
    #[default]
    Refused,
    Elections,
    Everything,
}

impl ControllerTrial {
    pub fn notice(self) -> Option<&'static str> {
        match self {
            Self::Refused => None,
            Self::Elections => Some(
                "WARNING: this process stands for election as cluster controller on trial. It \
                 refuses to lead a database with regions, backup workers or encryption at rest: \
                 such a database is not available while this process leads it. It recruits \
                 nothing for blob granules.\n",
            ),
            Self::Everything => Some(
                "WARNING: this process stands for election as cluster controller on trial, with \
                 parts that were never tried in a cluster: encryption at rest and blob granules. \
                 Use it only for data you can lose. It refuses to lead a database with regions \
                 or backup workers.\n",
            ),
        }
    }
}

impl FromStr for ControllerTrial {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        match text {
            "elections" => Ok(Self::Elections),
            "everything" => Ok(Self::Everything),
            _ => Err(format!(
                "{UNPROVEN_CONTROLLER} takes `elections' or `everything', not `{text}'"
            )),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Company {
    elsewhere: Vec<Class>,
    pub storage: StorageTrial,
    pub distributor: DistributorTrial,
    pub controller: ControllerTrial,
}

impl Company {
    fn needed(class: Class) -> &'static [Alternatives] {
        match class {
            Class::Master => &[&[Class::DataDistributor]],
            Class::Resolution
            | Class::CommitProxy
            | Class::GrvProxy
            | Class::Ratekeeper
            | Class::DataDistributor
            | Class::ConsistencyScan
            | Class::EncryptKeyProxy
            | Class::Backup
            | Class::BlobWorker
            | Class::BlobManager
            | Class::ClusterController => &[&[Class::Stateless, Class::Unset]],
            Class::Log | Class::Transaction => &[
                &[Class::Stateless, Class::Unset],
                &[Class::Storage, Class::Unset],
            ],
            Class::Storage => &[
                &[Class::Stateless, Class::Unset],
                &[Class::Log, Class::Transaction, Class::Unset],
            ],
            _ => &[],
        }
    }

    fn plays(&self, class: Class) -> bool {
        PLAYABLE.contains(&class)
            || (class == Class::Storage && self.storage != StorageTrial::Refused)
            || (class == Class::DataDistributor && self.distributor != DistributorTrial::Refused)
            || (class == Class::ClusterController && self.controller != ControllerTrial::Refused)
    }

    pub fn suits(&self, class: Class) -> Suitability {
        let needed = Self::needed(class).iter();
        let present = |class: &Class| self.elsewhere.contains(class);
        let mut missing = needed.filter(|group| !group.iter().any(present));
        match (self.plays(class), missing.next()) {
            (false, _) => Suitability::Unplayable,
            (true, Some(group)) => Suitability::Lonely(group),
            (true, None) => Suitability::Suitable,
        }
    }

    fn objection(&self, class: Class) -> Option<String> {
        match (self.suits(class), class) {
            (Suitability::Suitable, _) => None,
            (Suitability::Unplayable, Class::Storage) => Some(unproven_storage()),
            (Suitability::Unplayable, Class::DataDistributor) => Some(unproven_distributor()),
            (Suitability::Unplayable, Class::ClusterController) => Some(unproven_controller()),
            (Suitability::Unplayable, _) => Some(unplayable(class)),
            (Suitability::Lonely(_), _) => Some(lonely(class)),
        }
    }
}

fn others(text: &str) -> Result<Vec<Class>, String> {
    let classes = text.split(',').map(|name| {
        let unknown = |_| format!("unknown process class `{name}' after {ELSEWHERE}");
        name.parse().map_err(unknown)
    });
    classes.collect()
}

struct Extracted {
    words: Vec<String>,
    value: Option<String>,
}

fn extracted(words: &[String], name: &str) -> Result<Extracted, String> {
    match words.iter().position(|word| word == name) {
        Some(at) => {
            let missing = || format!("{name} needs a value");
            let value = words.get(at + 1).ok_or_else(missing)?.clone();
            Ok(Extracted {
                words: [&words[..at], &words[at + 2..]].concat(),
                value: Some(value),
            })
        }
        None => Ok(Extracted {
            words: words.to_vec(),
            value: None,
        }),
    }
}

pub struct Spoken {
    pub words: Vec<String>,
    pub company: Company,
}

impl Spoken {
    pub fn heard(words: &[String]) -> Result<Self, String> {
        let company = extracted(words, ELSEWHERE)?;
        let storage = extracted(&company.words, UNPROVEN_STORAGE)?;
        let distributor = extracted(&storage.words, UNPROVEN_DISTRIBUTOR)?;
        let controller = extracted(&distributor.words, UNPROVEN_CONTROLLER)?;
        let elsewhere = company.value.as_deref().map(others);
        let storage_trial = storage.value.as_deref().map(str::parse);
        let distributor_trial = distributor.value.as_deref().map(str::parse);
        let controller_trial = controller.value.as_deref().map(str::parse);
        Ok(Self {
            words: controller.words,
            company: Company {
                elsewhere: elsewhere.transpose()?.unwrap_or_default(),
                storage: storage_trial.transpose()?.unwrap_or_default(),
                distributor: distributor_trial.transpose()?.unwrap_or_default(),
                controller: controller_trial.transpose()?.unwrap_or_default(),
            },
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Support {
    Honoured,
    Ignored,
    Refused(&'static str),
}

const NO_TESTS: &str = "it runs no tests and tools";
const NO_LOCAL_SETTINGS: &str = "it reads no local configuration folder";
const NO_METRICS_CLUSTER: &str = "it writes no metrics into a cluster";
const NO_FUTURE: &str = "it speaks only its own protocol version";

pub fn support(step: &Step) -> Support {
    match step.topic {
        Topic::MetricsFile | Topic::MetricsPrefix if step.value.is_empty() => Support::Honoured,
        Topic::Say
        | Topic::Complain
        | Topic::MalformedKnob
        | Topic::ClusterFile
        | Topic::DataFolder
        | Topic::LogFolder
        | Topic::LogGroup
        | Topic::Machine
        | Topic::Datacenter
        | Topic::Class
        | Topic::Knob
        | Topic::DerivedKnob
        | Topic::Locality
        | Topic::TraceFormat
        | Topic::AllowedPrograms
        | Topic::TlsCertificates
        | Topic::TlsKey
        | Topic::TlsPeers
        | Topic::TlsPassword
        | Topic::TlsAuthorities
        | Topic::BlobCredentials
        | Topic::ProfilerReady
        | Topic::FileSystem
        | Topic::Parent
        | Topic::InsecureKms
        | Topic::TrustedSubnet
        | Topic::PublicKeyFile => Support::Honoured,
        Topic::Tracer
        | Topic::Crash
        | Topic::Unbuffered
        | Topic::Buffered
        | Topic::TraceClock
        | Topic::UntestedCredentials
        | Topic::Profiler => Support::Ignored,
        Topic::StoreFile
        | Topic::TestFile
        | Topic::Key
        | Topic::TestParameter
        | Topic::TestServers
        | Topic::NewClusterKey
        | Topic::FlowProcessName
        | Topic::FlowProcessEndpoint => Support::Refused(NO_TESTS),
        Topic::MetricsFile | Topic::MetricsPrefix => Support::Refused(NO_METRICS_CLUSTER),
        Topic::ConfigurationFolder => Support::Refused(NO_LOCAL_SETTINGS),
        Topic::FutureProtocol => Support::Refused(NO_FUTURE),
    }
}

fn unplayable(class: Class) -> String {
    let playable = PLAYABLE.map(Class::name).join(", ");
    format!(
        "this program cannot serve as a process of class `{}', the cluster would give it roles it \
         does not have; possible classes: {playable}",
        class.name()
    )
}

const LOG_NOTICE: &str = "NOTE: this process keeps transaction logs in Redwood only. The cluster needs \
                          `configure log_engine=ssd-redwood-1' for that; otherwise it refuses and \
                          takes no log. A later `configure ssd' sets the log engine back to \
                          ssd-2. It cannot open encrypted Redwood files.\n";

pub fn log_notice(class: Class) -> Option<&'static str> {
    match class {
        Class::Log | Class::Transaction => Some(LOG_NOTICE),
        _ => None,
    }
}

fn unproven_storage() -> String {
    format!(
        "this program does not store data as a process of class `storage' yet: its storage server \
         is still being tested. To try it on data you can lose, add {UNPROVEN_STORAGE} redwood; \
         the database must use Redwood then (`configure ssd-redwood-1'), the default engine of a \
         new database does not work"
    )
}

fn unproven_distributor() -> String {
    format!(
        "this program distributes data as a process of class `data_distributor' only on trial. To \
         try it on data you can lose, add {UNPROVEN_DISTRIBUTOR} move"
    )
}

fn unproven_controller() -> String {
    format!(
        "this program does not lead a cluster as a process of class `cluster_controller' yet: it \
         can be elected, but it cannot recover a database. To try the election on data you can \
         lose, add {UNPROVEN_CONTROLLER} elections"
    )
}

fn lonely(class: Class) -> String {
    let groups = Company::needed(class).iter();
    let groups = groups.map(|group| group.iter().map(|class| class.name()).collect::<Vec<_>>());
    let groups: Vec<String> = groups.map(|group| group.join(" or ")).collect();
    let example = Company::needed(class).iter();
    let example: Vec<&str> = example.map(|group| group[0].name()).collect();
    format!(
        "without other processes for them, the cluster gives a process of class `{}' roles that \
         this program does not have, and stands still while it refuses them. Keep running \
         processes of class {} on another program, and confirm it with {ELSEWHERE} {}",
        class.name(),
        groups.join(" and of class "),
        example.join(",")
    )
}

pub fn objection(settings: &Settings, class: Class, company: &Company) -> Option<String> {
    let role = settings.figures.role;
    let wrong_role = (role != Role::Server)
        .then(|| "this program is only a server process (role fdbd)".to_owned());
    let refused = settings.steps.iter().find_map(|step| match support(step) {
        Support::Refused(reason) => Some(format!(
            "this program cannot follow the option for {:?}: {reason}",
            step.topic
        )),
        Support::Honoured | Support::Ignored => None,
    });
    wrong_role.or(refused).or_else(|| company.objection(class))
}

pub fn ignored(steps: &[Step]) -> Vec<Step> {
    let steps = steps.iter();
    let ignored = steps.filter(|step| support(step) == Support::Ignored);
    ignored.cloned().collect()
}
