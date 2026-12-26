use std::{fs, fs::File, ops::ControlFlow};

use crustacean_core::address::Address;
use crustacean_management::staff::Class;
use crustacean_options::{
    Complaint, Found, Matching, Options, Strangers,
    amount::{ByteCount, Scanned, suffix_of},
    number,
};

use crate::{
    choice::{Choice, spellings},
    role::Role,
    stop::Stop,
};

const AUTOMATIC: &str = "auto:";
const PAGE: u64 = 4096;
const GIBIBYTE: u64 = 1 << 30;
const LOG_SIZE: u64 = 10 << 20;
const LOG_TOTAL: u64 = 10 * LOG_SIZE;
const KNOB_PREFIX: &str = "FDB_KNOB_";
const BLANKS: [char; 3] = [' ', '\t', '\r'];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Topic {
    Say,
    Complain,
    ClusterFile,
    FileSystem,
    DataFolder,
    LogFolder,
    LogGroup,
    Parent,
    Tracer,
    StoreFile,
    TestFile,
    Key,
    Machine,
    Datacenter,
    Class,
    Crash,
    Unbuffered,
    Buffered,
    TraceClock,
    Knob,
    DerivedKnob,
    TestParameter,
    Locality,
    TestServers,
    MetricsFile,
    MetricsPrefix,
    TraceFormat,
    AllowedPrograms,
    BlobCredentials,
    UntestedCredentials,
    ConfigurationFolder,
    Profiler,
    FlowProcessName,
    FlowProcessEndpoint,
    TrustedSubnet,
    NewClusterKey,
    PublicKeyFile,
    InsecureKms,
    FutureProtocol,
    TlsCertificates,
    TlsKey,
    TlsPeers,
    TlsPassword,
    TlsAuthorities,
    MalformedKnob,
    ProfilerReady,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    pub topic: Topic,
    pub name: String,
    pub value: String,
}

impl Step {
    fn new(topic: Topic, value: impl Into<String>) -> Self {
        Self::named(topic, "", value)
    }

    fn named(topic: Topic, name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            topic,
            name: name.into(),
            value: value.into(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Switch {
    Off,
    On,
}

impl Switch {
    fn read(text: &str) -> Option<Self> {
        match text {
            "on" => Some(Self::On),
            "off" => Some(Self::Off),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Configuration {
    Disabled,
    Simple,
    Paxos,
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Figures {
    pub role: Role,
    pub configuration: Configuration,
    pub buggify: Switch,
    pub fault_injection: Switch,
    pub restarting: Switch,
    pub thread_pool: Switch,
    pub test_on_servers: Switch,
    pub urgent_check: Switch,
    pub io_warns_only: Switch,
    pub prints_time: Switch,
    pub testers: i32,
    pub seed: u32,
    pub log_size: u64,
    pub log_total: u64,
    pub memory: u64,
    pub virtual_memory: u64,
    pub storage_memory: u64,
    pub profiled_memory: u64,
    pub io_seconds: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Connection {
    Unneeded,
    FromSeedFile,
    FromSeedString,
    Found,
}

#[derive(Clone, Debug, Default)]
pub struct Environment {
    pub blob_credentials: Option<String>,
    pub knobs: Vec<String>,
}

impl Environment {
    pub fn current() -> Self {
        let variables = std::env::vars_os().map(|(name, value)| {
            let (name, value) = (name.to_string_lossy(), value.to_string_lossy());
            format!("{name}={value}")
        });
        let variables = variables.collect::<Vec<_>>();
        let knobs = variables.iter().filter_map(|variable| {
            let knob = variable.strip_prefix(KNOB_PREFIX)?;
            Some(knob.to_owned())
        });
        let credentials = variables
            .iter()
            .find_map(|variable| variable.strip_prefix("FDB_BLOB_CREDENTIALS="));
        Self {
            blob_credentials: credentials.map(String::from),
            knobs: knobs.collect(),
        }
    }
}

#[derive(Clone, Debug, Default)]
struct Files {
    cluster: String,
    seed: String,
    seed_text: String,
    metrics: String,
    metrics_prefix: String,
    test: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Settings {
    pub figures: Figures,
    pub steps: Vec<Step>,
    pub public: Vec<String>,
    pub listened: Vec<String>,
    files: Files,
    environment: Environment,
    log_total: Option<u64>,
    log_count: Option<i32>,
    has_key: bool,
    has_test_servers: bool,
    new_cluster_key: String,
}

pub struct Reading {
    pub settings: Settings,
    pub stop: Option<Stop>,
}

fn complaint_about(found: &Found<Choice>, complaint: Complaint) -> Stop {
    let text = &found.text;
    let complaint = match complaint {
        Complaint::InvalidArgument => format!("ERROR: invalid argument to option `{text}'\n"),
        Complaint::UnwantedArgument => format!("ERROR: argument given for option `{text}'\n"),
        Complaint::MissingArgument => format!("ERROR: missing argument for option `{text}'\n"),
        Complaint::UnknownOption => format!("ERROR: unknown option: `{text}'\n"),
        Complaint::AmbiguousOption => "ERROR: error parsing options\n".into(),
    };
    Stop::misused(complaint)
}

fn unreadable(what: &str, text: &str) -> Stop {
    Stop::misused(format!("ERROR: {what} `{text}'\n"))
}

fn size(what: &str, text: &str, unit: &str) -> Result<u64, Stop> {
    let size = ByteCount::parse(text, unit).map(|size| size.0);
    size.ok_or_else(|| unreadable(what, text))
}

fn suffix(option: &str, what: &str, found: &Found<Choice>) -> Result<String, Stop> {
    let written = &found.written;
    let suffix = suffix_of(option, written).map(String::from);
    suffix.ok_or_else(|| {
        let complaint = format!("ERROR: unable to parse {what} '{written}'\n");
        Stop::refused(complaint)
    })
}

fn is_cluster_key(key: &str) -> bool {
    let is_plain = |letter: char| letter.is_ascii_alphanumeric();
    key.split_once(':').is_some_and(|(description, id)| {
        let is_described = |letter| is_plain(letter) || letter == '_';
        description.chars().all(is_described) && id.chars().all(is_plain)
    })
}

impl Settings {
    fn new(seed: u32, environment: Environment) -> Self {
        Self {
            figures: Figures {
                role: Role::Server,
                configuration: Configuration::Paxos,
                buggify: Switch::Off,
                fault_injection: Switch::On,
                restarting: Switch::Off,
                thread_pool: Switch::Off,
                test_on_servers: Switch::Off,
                urgent_check: Switch::Off,
                io_warns_only: Switch::Off,
                prints_time: Switch::Off,
                testers: 1,
                seed,
                log_size: LOG_SIZE,
                log_total: LOG_TOTAL,
                memory: 8 * GIBIBYTE,
                virtual_memory: 0,
                storage_memory: GIBIBYTE,
                profiled_memory: u64::MAX,
                io_seconds: 0.0,
            },
            steps: Vec::new(),
            public: Vec::new(),
            listened: Vec::new(),
            files: Files::default(),
            environment,
            log_total: None,
            log_count: None,
            has_key: false,
            has_test_servers: false,
            new_cluster_key: String::new(),
        }
    }

    pub fn read(words: Vec<String>, seed: u32, environment: Environment) -> Reading {
        let settings = Self::new(seed, environment);
        match words.is_empty() {
            true => Reading {
                settings,
                stop: Some(Stop::Usage),
            },
            false => {
                let options = Options::new(spellings(), Matching::Exact, Strangers::Refused, words);
                settings.follow(options)
            }
        }
    }

    fn follow(mut self, mut options: Options<Choice>) -> Reading {
        let followed = options.try_for_each(|found| match self.take(&found) {
            Ok(()) => ControlFlow::Continue(()),
            Err(stop) => ControlFlow::Break(stop),
        });
        let stop = match followed {
            ControlFlow::Break(stop) => Some(stop),
            ControlFlow::Continue(()) => {
                self.tell(Topic::ProfilerReady, "");
                self.check_files().err()
            }
        };
        Reading {
            settings: self,
            stop,
        }
    }

    fn tell(&mut self, topic: Topic, value: impl Into<String>) {
        self.steps.push(Step::new(topic, value));
    }

    fn take(&mut self, found: &Found<Choice>) -> Result<(), Stop> {
        let given = found.given.clone();
        let given = given.map_err(|complaint| complaint_about(found, complaint))?;
        let given = given.unwrap_or_default();
        let choice = found.choice.ok_or(Stop::Usage)?;
        match choice {
            Choice::Help => Err(Stop::Help),
            Choice::DeveloperHelp => Err(Stop::DeveloperHelp),
            Choice::Version => Err(Stop::Version),
            Choice::BuildFlags => Err(Stop::BuildFlags),
            Choice::CodeProbes => Err(Stop::CodeProbes(given)),
            Choice::Knob
            | Choice::Profiler
            | Choice::TestParameter
            | Choice::Locality
            | Choice::TrustedSubnet => self.take_named(choice, found, &given),
            Choice::Role
            | Choice::Network
            | Choice::TraceClock
            | Choice::Tracer
            | Choice::Class
            | Choice::Buggify
            | Choice::FaultInjection
            | Choice::NewClusterKey
            | Choice::FlowProcessEndpoint => self.take_chosen(choice, &given),
            Choice::ProfiledMemory
            | Choice::LogSize
            | Choice::LogCount
            | Choice::LogTotal
            | Choice::Seed
            | Choice::Memory
            | Choice::VirtualMemory
            | Choice::StorageMemory
            | Choice::CacheMemory
            | Choice::TesterCount
            | Choice::IoTrust => self.take_measured(choice, &given),
            _ => {
                self.take_text(choice, given);
                Ok(())
            }
        }
    }

    fn take_named(
        &mut self,
        choice: Choice,
        found: &Found<Choice>,
        value: &str,
    ) -> Result<(), Stop> {
        let (topic, name) = match choice {
            Choice::Profiler => (
                Topic::Profiler,
                suffix("--profiler", "profiler option", found)?,
            ),
            Choice::TestParameter => (
                Topic::TestParameter,
                suffix("--test", "unit test option", found)?,
            ),
            Choice::Locality => {
                let key = suffix("--locality", "locality key", found)?;
                (Topic::Locality, key.to_ascii_lowercase())
            }
            Choice::TrustedSubnet => (
                Topic::TrustedSubnet,
                suffix("--trusted-subnet", "locality key", found)?,
            ),
            _ => (Topic::Knob, suffix("--knob", "knob option", found)?),
        };
        self.steps.push(Step::named(topic, name, value));
        Ok(())
    }

    fn take_chosen(&mut self, choice: Choice, given: &str) -> Result<(), Stop> {
        match choice {
            Choice::Role => {
                let role = Role::named(given);
                self.figures.role = role.ok_or_else(|| unreadable("Unknown role", given))?;
                Ok(())
            }
            Choice::Network => {
                self.figures.thread_pool = match given {
                    "net2" => Ok(self.figures.thread_pool),
                    "net2-threadpool" => Ok(Switch::On),
                    _ => Err(unreadable("Unknown network implementation", given)),
                }?;
                Ok(())
            }
            Choice::TraceClock => match given {
                "realtime" | "now" => {
                    self.tell(Topic::TraceClock, given);
                    Ok(())
                }
                _ => Err(unreadable("Unknown clock source", given)),
            },
            Choice::Tracer => {
                let tracer = match given.to_ascii_lowercase().as_str() {
                    "none" | "disabled" => Some("disabled"),
                    "logfile" | "file" | "log_file" => Some("log_file"),
                    "network_lossy" => Some("network_lossy"),
                    _ => None,
                };
                let tracer = tracer.ok_or_else(|| {
                    let complaint = format!("ERROR: Unknown or unsupported tracer: `{given}'");
                    Stop::misused(complaint)
                })?;
                self.tell(Topic::Tracer, tracer);
                Ok(())
            }
            Choice::Class => {
                self.tell(Topic::Class, given);
                match Class::is_known(given.as_bytes()) {
                    true => Ok(()),
                    false => Err(unreadable("Unknown machine class", given)),
                }
            }
            Choice::Buggify => {
                let switch = Switch::read(given);
                self.figures.buggify =
                    switch.ok_or_else(|| unreadable("Unknown buggify state", given))?;
                Ok(())
            }
            Choice::FaultInjection => {
                let switch = Switch::read(given);
                self.figures.fault_injection =
                    switch.ok_or_else(|| unreadable("Unknown fault injection state", given))?;
                Ok(())
            }
            Choice::NewClusterKey => {
                self.new_cluster_key = given.into();
                self.tell(Topic::NewClusterKey, given);
                match is_cluster_key(given) {
                    true => Ok(()),
                    false => Err(Stop::refused(format!(
                        "Invalid cluster key(description:id) '{given}' from --new-cluster-key\n"
                    ))),
                }
            }
            _ => self.take_endpoint(given),
        }
    }

    fn take_endpoint(&mut self, given: &str) -> Result<(), Stop> {
        let parts = given.split(',').collect::<Vec<_>>();
        let listed = parts.iter().map(|part| format!("{part} "));
        let listed = listed.collect::<String>();
        self.tell(Topic::Say, format!("{given}\n{listed}\n"));
        let [address, first, second] = <[&str; 3]>::try_from(parts).map_err(|parts| {
            Stop::refused(format!(
                "Invalid argument, expected 3 elements in --process-endpoint got {}\n",
                parts.len()
            ))
        })?;
        let address = address.parse::<Address>().map_err(|_| {
            let complaint = format!("Could not parse network address {address}\n");
            Stop::refused(complaint)
        })?;
        let halves = number::leading(first).zip(number::leading(second));
        let (first, second) = halves.ok_or_else(|| {
            let complaint = format!("Could not parse token {first},{second}\n");
            Stop::refused(complaint)
        })?;
        let token = format!("{first:016x}{second:016x}");
        self.tell(
            Topic::Say,
            format!("flowProcessEndpoint: {address}, token: {token}\n"),
        );
        let endpoint = Step::named(Topic::FlowProcessEndpoint, address.to_string(), token);
        self.steps.push(endpoint);
        Ok(())
    }

    fn take_measured(&mut self, choice: Choice, given: &str) -> Result<(), Stop> {
        let figures = &mut self.figures;
        match choice {
            Choice::ProfiledMemory => {
                let size = number::whole(given);
                figures.profiled_memory =
                    size.ok_or_else(|| unreadable("Unrecognized memory size", given))?;
            }
            Choice::LogSize => figures.log_size = size("Could not parse logsize", given, "")?,
            Choice::LogTotal => {
                let total = size("Could not parse maxlogssize", given, "")?;
                self.log_total = Some(total);
            }
            Choice::LogCount => {
                let count = number::whole(given).map(|count| count as i32);
                let count = count
                    .ok_or_else(|| unreadable("Unrecognized maximum number of logs", given))?;
                self.log_count = Some(count);
            }
            Choice::Seed => {
                let seed = number::whole_in_any_base(given).map(|seed| seed as u32);
                figures.seed =
                    seed.ok_or_else(|| unreadable("Could not parse random seed", given))?;
            }
            Choice::Memory => {
                figures.memory = size("Could not parse memory limit from", given, "MiB")?;
            }
            Choice::VirtualMemory => {
                figures.virtual_memory =
                    size("Could not parse virtual memory limit from", given, "MiB")?;
            }
            Choice::StorageMemory => {
                figures.storage_memory =
                    size("Could not parse storage memory limit from", given, "MB")?;
            }
            Choice::CacheMemory => {
                let cache = size("Could not parse cache memory limit from", given, "MiB")?;
                let whole = (cache / PAGE * PAGE).cast_signed().to_string();
                self.steps
                    .push(Step::named(Topic::DerivedKnob, "page_cache_4k", whole));
            }
            Choice::TesterCount => {
                let count = Scanned::narrow(given).or_blank(figures.testers.into());
                let count = count.map(|count| count as i32);
                figures.testers =
                    count.ok_or_else(|| unreadable("Could not parse numtesters", given))?;
            }
            _ => {
                let seconds = match given.trim_ascii_start() {
                    "" => Some(figures.io_seconds),
                    given => number::leading_real(given),
                };
                figures.io_seconds =
                    seconds.ok_or_else(|| unreadable("Could not parse io_trust_seconds", given))?;
            }
        }
        Ok(())
    }

    fn take_text(&mut self, choice: Choice, given: String) {
        let parts = || given.split(',').map(String::from);
        match choice {
            Choice::PublicAddress => self.public.extend(parts()),
            Choice::ListenAddress => self.listened.extend(parts()),
            Choice::SeedFile => self.files.seed = given,
            Choice::SeedString => self.files.seed_text = given,
            Choice::MetricsFile => self.files.metrics = given,
            Choice::MetricsPrefix => self.files.metrics_prefix = given,
            Choice::Restarting => self.figures.restarting = Switch::On,
            Choice::TestOnServers => self.figures.test_on_servers = Switch::On,
            Choice::UrgentConsistencyCheck => self.figures.urgent_check = Switch::On,
            Choice::IoWarnOnly => self.figures.io_warns_only = Switch::On,
            Choice::PrintSimulatedTime => self.figures.prints_time = Switch::On,
            Choice::TestConfiguration => self.figures.configuration = Configuration::Simple,
            Choice::NoConfiguration => self.figures.configuration = Configuration::Disabled,
            Choice::ClusterFile => {
                self.files.cluster.clone_from(&given);
                self.tell(Topic::ClusterFile, given);
            }
            Choice::TestFile => {
                self.files.test = Some(given.clone());
                self.tell(Topic::TestFile, given);
            }
            Choice::Key => {
                self.has_key = true;
                self.tell(Topic::Key, given);
            }
            Choice::TestServers => {
                self.has_test_servers = !given.is_empty();
                self.tell(Topic::TestServers, given);
            }
            Choice::BlobCredentials => self.take_credentials(given),
            Choice::FlowProcessName => {
                self.tell(Topic::Say, format!("{given}\n"));
                self.tell(Topic::FlowProcessName, given);
            }
            Choice::TraceFormat => {
                let known = matches!(given.as_str(), "xml" | "json").then_some(Topic::TraceFormat);
                let warning = format!("WARNING: Unrecognized trace format `{given}'\n");
                self.steps.push(known.map_or_else(
                    || Step::new(Topic::Complain, warning),
                    |topic| Step::new(topic, &given),
                ));
            }
            Choice::FutureProtocol => {
                let wanted = (given == "true").then_some(Topic::FutureProtocol);
                let steps = wanted.map(|topic| Step::new(topic, given));
                self.steps.extend(steps);
            }
            Choice::KmsInsecure => {
                self.tell(Topic::InsecureKms, "");
                self.derive_knob("rest_kms_allow_not_secure_connection", "true".into());
            }
            Choice::KmsDiscovery => {
                self.derive_knob("rest_kms_connector_discover_kms_url_file", given);
            }
            Choice::KmsConnector => self.derive_knob("kms_connector_type", given),
            Choice::KmsToken => {
                self.derive_knob("rest_kms_connector_validation_token_details", given);
            }
            Choice::KmsKeys => {
                self.derive_knob("rest_kms_connector_get_encryption_keys_endpoint", given);
            }
            Choice::KmsLatestKeys => {
                let knob = "rest_kms_connector_get_latest_encryption_keys_endpoint";
                self.derive_knob(knob, given);
            }
            Choice::KmsBlobMetadata => {
                self.derive_knob("rest_kms_connector_get_blob_metadata_endpoint", given);
            }
            choice => {
                let steps = passed_on(choice).map(|topic| Step::new(topic, given));
                self.steps.extend(steps);
            }
        }
    }

    fn derive_knob(&mut self, name: &str, value: String) {
        self.steps
            .push(Step::named(Topic::DerivedKnob, name, value));
    }

    fn take_credentials(&mut self, given: String) {
        self.tell(Topic::Say, format!("blob credential file:{given}\n"));
        self.tell(Topic::BlobCredentials, given);
        let listed = self.environment.blob_credentials.clone();
        listed.iter().for_each(|listed| {
            let warning = "[WARNING] Set blob credetial via env variable is not tested yet\n";
            self.tell(Topic::Complain, warning);
            self.tell(Topic::UntestedCredentials, "");
            let files = listed.split(':').filter(|file| !file.is_empty());
            files.for_each(|file| self.tell(Topic::BlobCredentials, file));
        });
    }

    fn check_files(&mut self) -> Result<(), Stop> {
        let Files {
            cluster,
            seed,
            seed_text,
            metrics,
            metrics_prefix,
            ..
        } = &self.files;
        let is_seeded = !seed.is_empty() || !seed_text.is_empty();
        let has_metrics = !metrics.is_empty() && metrics != cluster;
        let complaint = match (seed.as_str(), seed_text.as_str(), cluster.as_str()) {
            (seed, text, _) if !seed.is_empty() && !text.is_empty() => Some(
                "--seed-cluster-file and --seed-connection-string may not both be specified at \
                 once.\n",
            ),
            (_, _, "") if is_seeded => Some(
                "If -seed-cluster-file or --seed-connection-string is specified, -C must be \
                 specified as well.\n",
            ),
            _ if has_metrics && metrics_prefix.is_empty() => {
                Some("If a metrics cluster file is specified, a metrics prefix is required.\n")
            }
            _ => None,
        };
        let steps = [
            Step::new(
                Topic::MetricsFile,
                match has_metrics {
                    true => metrics.as_str(),
                    false => "",
                },
            ),
            Step::new(Topic::MetricsPrefix, metrics_prefix),
        ];
        self.steps.extend(steps);
        complaint.map_or(Ok(()), |complaint| Err(Stop::refused(complaint)))
    }

    pub fn connection(&self) -> Connection {
        let mut public = self.public.iter();
        let is_automatic = public.any(|address| address.starts_with(AUTOMATIC));
        let is_needed = self.figures.role.needs_cluster() || is_automatic;
        let is_seeded = !self.files.seed.is_empty() || !self.files.seed_text.is_empty();
        let is_absent = || File::open(&self.files.cluster).is_err();
        match (
            is_needed,
            is_seeded && is_absent(),
            self.files.seed.is_empty(),
        ) {
            (false, _, _) => Connection::Unneeded,
            (true, true, false) => Connection::FromSeedFile,
            (true, true, true) => Connection::FromSeedString,
            (true, false, _) => Connection::Found,
        }
    }

    pub fn seed(&self) -> &str {
        match self.files.seed.as_str() {
            "" => &self.files.seed_text,
            file => file,
        }
    }

    pub fn settle(&mut self, cluster_key: Option<&str>) -> Result<Vec<Step>, Stop> {
        self.figures.buggify = match self.figures.role {
            Role::Simulation => self.overridden_buggify()?,
            _ => self.figures.buggify,
        };
        self.check_role(cluster_key)?;
        self.figures.log_total = self.logs_kept();
        let knobs = self.environment.knobs.iter();
        Ok(knobs.flat_map(|knob| environment_knob(knob)).collect())
    }

    fn overridden_buggify(&self) -> Result<Switch, Stop> {
        let path = self.files.test.as_deref().unwrap_or("tests/default.txt");
        let text = fs::read(path).map(|text| String::from_utf8_lossy(&text).into_owned());
        let text = text.unwrap_or_else(|_| "buggify=off".into());
        let trimmed = |text: &str| text.trim_matches(BLANKS).to_owned();
        let mut lines = text.split('\n').map(trimmed);
        let value = lines.find_map(|line| {
            let setting = Some(line.as_str()).filter(|line| !line.starts_with(';'));
            let (name, value) = setting?.split_once('=')?;
            (trimmed(name) == "buggify").then(|| trimmed(value))
        });
        match value.as_deref() {
            None => Ok(self.figures.buggify),
            Some("on" | "true") => Ok(Switch::On),
            Some("off" | "false") => Ok(Switch::Off),
            Some(value) => Err(Stop::refused(format!(
                "ERROR: Unknown buggify override state `{value}'\n"
            ))),
        }
    }

    fn check_role(&self, cluster_key: Option<&str>) -> Result<(), Stop> {
        let new_key = self.new_cluster_key.as_str();
        let is_same = cluster_key == Some(new_key);
        let complaint = match self.figures.role {
            Role::SearchMutations if !self.has_key => Some("ERROR: please specify a target key\n"),
            Role::NetworkTestClient if !self.has_test_servers => {
                Some("ERROR: please specify --testservers\n")
            }
            Role::ChangeClusterKey if new_key.is_empty() => {
                Some("ERROR: please specify --new-cluster-key\n")
            }
            Role::ChangeClusterKey if is_same => {
                Some("ERROR: the new cluster key is the same as the old one\n")
            }
            _ => None,
        };
        complaint.map_or(Ok(()), |complaint| Err(Stop::misused(complaint)))
    }

    pub fn check_memory(&self, cache: i64) -> Result<(), Stop> {
        let Figures {
            memory,
            virtual_memory,
            ..
        } = self.figures;
        let is_least = |limit: u64| (limit > 0).then_some(limit);
        let complaint = match (is_least(memory), is_least(virtual_memory)) {
            (Some(memory), Some(most)) if memory > most => {
                Some("ERROR : --memory-vsize has to be no less than --memory")
            }
            (Some(memory), _) if memory <= cache.cast_unsigned() => {
                Some("ERROR: --memory has to be larger than --cache-memory\n")
            }
            _ => None,
        };
        complaint.map_or(Ok(()), |complaint| Err(Stop::refused(complaint)))
    }

    fn logs_kept(&self) -> u64 {
        let product = self
            .log_count
            .map(|count| i64::from(count).cast_unsigned())
            .map(|count| count.wrapping_mul(self.figures.log_size));
        match (self.log_total, product) {
            (None, None) => LOG_TOTAL,
            (Some(total), None) => total,
            (None, Some(product)) => product,
            (Some(total), Some(product)) if total == 0 || self.log_count == Some(0) => {
                total.max(product)
            }
            (Some(total), Some(product)) => total.min(product),
        }
    }
}

fn passed_on(choice: Choice) -> Option<Topic> {
    match choice {
        Choice::FileSystem => Some(Topic::FileSystem),
        Choice::DataFolder => Some(Topic::DataFolder),
        Choice::LogFolder => Some(Topic::LogFolder),
        Choice::LogGroup => Some(Topic::LogGroup),
        Choice::Parent => Some(Topic::Parent),
        Choice::StoreFile => Some(Topic::StoreFile),
        Choice::Machine => Some(Topic::Machine),
        Choice::Datacenter => Some(Topic::Datacenter),
        Choice::Crash => Some(Topic::Crash),
        Choice::Unbuffered => Some(Topic::Unbuffered),
        Choice::Buffered => Some(Topic::Buffered),
        Choice::AllowedPrograms => Some(Topic::AllowedPrograms),
        Choice::ConfigurationFolder => Some(Topic::ConfigurationFolder),
        Choice::PublicKeyFile => Some(Topic::PublicKeyFile),
        Choice::TlsCertificates => Some(Topic::TlsCertificates),
        Choice::TlsKey => Some(Topic::TlsKey),
        Choice::TlsPeers => Some(Topic::TlsPeers),
        Choice::TlsPassword => Some(Topic::TlsPassword),
        Choice::TlsAuthorities => Some(Topic::TlsAuthorities),
        _ => None,
    }
}

fn environment_knob(knob: &str) -> Vec<Step> {
    match knob.split_once('=') {
        Some((name, value)) => vec![Step::named(Topic::Knob, name, value)],
        None => {
            let variable = format!("{KNOB_PREFIX}{knob}");
            let complaint = format!("Error: malformed environment knob option: {variable}\n");
            vec![
                Step::new(Topic::Complain, complaint),
                Step::new(Topic::MalformedKnob, variable),
            ]
        }
    }
}
