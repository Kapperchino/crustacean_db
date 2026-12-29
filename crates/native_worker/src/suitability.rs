use std::str::FromStr;

use crustacean_core::address::{Address, ENCRYPTED};
use crustacean_launch::{
    role::Role,
    settings::{Settings, Step, Topic},
};

use crate::class::Class;

pub const PLAYABLE: [Class; 5] = [
    Class::Resolution,
    Class::Master,
    Class::GrvProxy,
    Class::Ratekeeper,
    Class::Coordinator,
];

const ELSEWHERE: &str = "--elsewhere";

type Alternatives = &'static [Class];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Suitability {
    Suitable,
    Unplayable,
    Lonely(Alternatives),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Company(Vec<Class>);

impl Company {
    fn needed(class: Class) -> &'static [Alternatives] {
        match class {
            Class::Master => &[&[Class::DataDistributor], &[Class::ConsistencyScan]],
            Class::Resolution | Class::GrvProxy | Class::Ratekeeper => {
                &[&[Class::Stateless, Class::Unset]]
            }
            _ => &[],
        }
    }

    pub fn suits(&self, class: Class) -> Suitability {
        let needed = Self::needed(class).iter();
        let mut missing = needed.filter(|group| !group.iter().any(|class| self.0.contains(class)));
        match (PLAYABLE.contains(&class), missing.next()) {
            (false, _) => Suitability::Unplayable,
            (true, Some(group)) => Suitability::Lonely(group),
            (true, None) => Suitability::Suitable,
        }
    }

    fn objection(&self, class: Class) -> Option<String> {
        match self.suits(class) {
            Suitability::Suitable => None,
            Suitability::Unplayable => Some(unplayable(class)),
            Suitability::Lonely(_) => Some(lonely(class)),
        }
    }
}

impl FromStr for Company {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let classes = text.split(',').map(|name| {
            let unknown = |_| format!("unknown process class `{name}' after {ELSEWHERE}");
            name.parse().map_err(unknown)
        });
        classes.collect::<Result<_, _>>().map(Self)
    }
}

pub struct Spoken {
    pub words: Vec<String>,
    pub company: Company,
}

impl Spoken {
    pub fn heard(words: &[String]) -> Result<Self, String> {
        match words.iter().position(|word| word == ELSEWHERE) {
            Some(at) => {
                let missing = || format!("{ELSEWHERE} needs process classes");
                let company = words.get(at + 1).ok_or_else(missing)?.parse()?;
                Ok(Self {
                    words: [&words[..at], &words[at + 2..]].concat(),
                    company,
                })
            }
            None => Ok(Self {
                words: words.to_vec(),
                company: Company::default(),
            }),
        }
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
