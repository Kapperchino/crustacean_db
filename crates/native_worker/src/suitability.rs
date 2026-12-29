use std::str::FromStr;

use crustacean_core::address::{Address, ENCRYPTED};
use crustacean_launch::{
    role::Role,
    settings::{Settings, Step, Topic},
};

use crustacean_worker::engine::Engine;

use crate::class::Class;

pub const PLAYABLE: [Class; 5] = [
    Class::Resolution,
    Class::Master,
    Class::GrvProxy,
    Class::Ratekeeper,
    Class::Coordinator,
];

const ELSEWHERE: &str = "--elsewhere";
const UNPROVEN_LOG: &str = "--unproven-log";
const UNPROVEN_STORAGE: &str = "--unproven-storage";

type Alternatives = &'static [Class];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Suitability {
    Suitable,
    Unplayable,
    Lonely(Alternatives),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LogTrial {
    #[default]
    Refused,
    Redwood,
    MemoryToo,
}

impl FromStr for LogTrial {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        match text {
            "redwood" => Ok(Self::Redwood),
            "memory" => Ok(Self::MemoryToo),
            _ => Err(format!("{UNPROVEN_LOG} takes `redwood', not `{text}'")),
        }
    }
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
                 default engine of a new database, ssd, is one of those. It serves neither change \
                 feeds nor encryption at rest.\n",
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

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Company {
    elsewhere: Vec<Class>,
    pub logs: LogTrial,
    pub storage: StorageTrial,
}

impl Company {
    fn needed(class: Class) -> &'static [Alternatives] {
        match class {
            Class::Master => &[&[Class::DataDistributor], &[Class::ConsistencyScan]],
            Class::Resolution | Class::GrvProxy | Class::Ratekeeper => {
                &[&[Class::Stateless, Class::Unset]]
            }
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
        let is_log = matches!(class, Class::Log | Class::Transaction);
        PLAYABLE.contains(&class)
            || (is_log && self.logs != LogTrial::Refused)
            || (class == Class::Storage && self.storage != StorageTrial::Refused)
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
            (Suitability::Unplayable, Class::Log | Class::Transaction) => Some(unproven(class)),
            (Suitability::Unplayable, Class::Storage) => Some(unproven_storage()),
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
        let logs = extracted(&company.words, UNPROVEN_LOG)?;
        let storage = extracted(&logs.words, UNPROVEN_STORAGE)?;
        let elsewhere = company.value.as_deref().map(others);
        let trial = logs.value.as_deref().map(str::parse);
        let storage_trial = storage.value.as_deref().map(str::parse);
        Ok(Self {
            words: storage.words,
            company: Company {
                elsewhere: elsewhere.transpose()?.unwrap_or_default(),
                logs: trial.transpose()?.unwrap_or_default(),
                storage: storage_trial.transpose()?.unwrap_or_default(),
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

const NO_ENCRYPTION: &str = "it cannot encrypt connections";
const NO_AUTHORIZATION: &str = "it cannot check who connects";
const NO_KEY_SERVICE: &str = "it cannot use encryption keys";
const NO_TESTS: &str = "it runs no tests and tools";
const NO_PARENT: &str = "it does not watch its parent process";
const NO_LOCAL_SETTINGS: &str = "it reads no local configuration folder";
const NO_METRICS_CLUSTER: &str = "it writes no metrics into a cluster";
const NO_MOUNT_CHECK: &str = "it does not check the file system of its data folder";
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
        | Topic::ProfilerReady => Support::Honoured,
        Topic::Tracer
        | Topic::Crash
        | Topic::Unbuffered
        | Topic::Buffered
        | Topic::TraceClock
        | Topic::AllowedPrograms
        | Topic::BlobCredentials
        | Topic::UntestedCredentials
        | Topic::Profiler => Support::Ignored,
        Topic::FileSystem => Support::Refused(NO_MOUNT_CHECK),
        Topic::Parent => Support::Refused(NO_PARENT),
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
        Topic::TrustedSubnet | Topic::PublicKeyFile => Support::Refused(NO_AUTHORIZATION),
        Topic::InsecureKms => Support::Refused(NO_KEY_SERVICE),
        Topic::FutureProtocol => Support::Refused(NO_FUTURE),
        Topic::TlsCertificates
        | Topic::TlsKey
        | Topic::TlsPeers
        | Topic::TlsPassword
        | Topic::TlsAuthorities => Support::Refused(NO_ENCRYPTION),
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

impl LogTrial {
    pub fn notice(self) -> Option<&'static str> {
        match self {
            Self::Refused => None,
            Self::Redwood | Self::MemoryToo => Some(
                "WARNING: this process keeps transaction logs on trial. It needs a cluster with \
                 `configure log_engine=ssd-redwood-1' and takes no log otherwise; a later \
                 `configure ssd' sets the log engine back to ssd-2. It cannot open encrypted \
                 Redwood files.\n",
            ),
        }
    }
}

fn unproven(class: Class) -> String {
    format!(
        "this program does not serve as a process of class `{}' yet: its transaction log is still \
         being tested. To try it on data you can lose, add {UNPROVEN_LOG} redwood; the cluster \
         must keep its logs in Redwood then (`configure log_engine=ssd-redwood-1'). A later \
         `configure ssd' sets the log engine back to ssd-2, which this program cannot use. \
         Encrypted Redwood files are refused",
        class.name()
    )
}

fn unproven_storage() -> String {
    format!(
        "this program does not store data as a process of class `storage' yet: its storage server \
         is still being tested. To try it on data you can lose, add {UNPROVEN_STORAGE} redwood; \
         the database must use Redwood then (`configure ssd-redwood-1'), the default engine of a \
         new database does not work"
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

fn unplaceable(settings: &Settings) -> Option<String> {
    let [public] = settings.public.as_slice() else {
        None?
    };
    let address: Address = public.parse().ok()?;
    let listened = settings.listened.iter();
    let elsewhere = listened.filter(|listened| *listened != "public" && *listened != public);
    let elsewhere = elsewhere.map(|listened| {
        format!("this program listens only on its public address, not on `{listened}'")
    });
    let encrypted = (address.flags & ENCRYPTED != 0)
        .then(|| format!("this program cannot listen on `{public}': {NO_ENCRYPTION}"));
    encrypted.into_iter().chain(elsewhere).next()
}

pub fn objection(settings: &Settings, class: Class, company: &Company) -> Option<String> {
    let role = settings.figures.role;
    let wrong_role = (role != Role::Server)
        .then(|| "this program is only a server process (role fdbd)".to_owned());
    let addresses = match settings.public.len() {
        0 | 1 => None,
        _ => Some("this program has only one public address".to_owned()),
    };
    let refused = settings.steps.iter().find_map(|step| match support(step) {
        Support::Refused(reason) => Some(format!(
            "this program cannot follow the option for {:?}: {reason}",
            step.topic
        )),
        Support::Honoured | Support::Ignored => None,
    });
    wrong_role
        .or(addresses)
        .or_else(|| unplaceable(settings))
        .or(refused)
        .or_else(|| company.objection(class))
}

pub fn ignored(steps: &[Step]) -> Vec<Step> {
    let steps = steps.iter();
    let ignored = steps.filter(|step| support(step) == Support::Ignored);
    ignored.cloned().collect()
}
