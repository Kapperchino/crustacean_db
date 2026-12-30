use std::{fs, io, path::PathBuf, time::Duration};

use bytes::Bytes;
use crustacean_core::address::Address;
use crustacean_event_log::{
    format::Format,
    log::{EventLog, Settings as LogSettings},
};
use crustacean_launch::{
    role::Role,
    settings::{Connection, Environment, Settings, Step, Topic},
    stop::Stop,
};
use crustacean_native_database::{
    cluster_file::ClusterFile,
    record::{described, replace},
};
use crustacean_native_files::mount::Mount;
use crustacean_native_network::{
    access::{AccessRules, Malformed, Subnet},
    cluster::Cluster,
};
use crustacean_native_vitals::parent::Parent;
use crustacean_runtime::event::Severity;
use crustacean_tls::settings::{Settings as Security, Wish};
use crustacean_wire::{interface::common::LocalityEntry, uid::Uid};

use crate::{
    addressing::Seats,
    class::Class,
    cluster_key::KeyChange,
    consistency_check::{Watch, own_place},
    machine::MachineId,
    suitability::{Company, Spoken, ignored, objection},
    tuning::{Knob, Tuned},
};

const PAGE_CACHE: &str = "page_cache_4k";
const USUAL_PAGE_CACHE: i64 = 2 << 30;
const ZONE: &str = "zoneid";
const MACHINE: &str = "machineid";

#[derive(Clone, Debug)]
pub struct Trace {
    pub folder: PathBuf,
    pub group: String,
    pub roll_bytes: u64,
    pub most_bytes: u64,
    pub format: Format,
}

impl Trace {
    fn of(settings: &Settings) -> Self {
        let last = |topic: Topic| {
            let steps = settings.steps.iter().rev();
            let mut chosen = steps.filter(|step| step.topic == topic && !step.value.is_empty());
            chosen.next().map(|step| step.value.as_str())
        };
        Self {
            folder: last(Topic::LogFolder).unwrap_or(".").into(),
            group: last(Topic::LogGroup).unwrap_or("default").to_owned(),
            roll_bytes: settings.figures.log_size,
            most_bytes: settings.figures.log_total,
            format: match last(Topic::TraceFormat) {
                Some("json") => Format::Json,
                _ => Format::Xml,
            },
        }
    }

    pub fn open(&self, address: Option<Address>) -> io::Result<EventLog> {
        EventLog::open(LogSettings {
            directory: self.folder.clone(),
            base: "trace".to_owned(),
            address,
            identifier: None,
            group: self.group.clone(),
            format: self.format,
            least_severity: Severity::Info,
            roll_bytes: self.roll_bytes as usize,
            most_bytes: self.most_bytes,
            partial_suffix: String::new(),
        })
    }
}

#[derive(Clone, Debug)]
pub struct Order {
    pub words: Vec<String>,
    pub cluster_file: PathBuf,
    pub cluster: Cluster,
    pub seats: Seats,
    pub data_folder: PathBuf,
    pub trace: Trace,
    pub memory: u64,
    pub parent: Parent,
    pub mount: Mount,
    pub programs: String,
    pub class: Class,
    pub company: Company,
    pub places: Vec<LocalityEntry>,
    pub machine: MachineId,
    pub tuned: Tuned,
    pub security: Security,
    pub access: AccessRules,
    pub ignored: Vec<Step>,
    pub blob_credentials: Vec<String>,
    pub remarks: Vec<Step>,
}

fn page_cache(steps: &[Step]) -> i64 {
    let mut chosen = steps.iter().rev();
    let chosen = chosen.find(|step| step.name == PAGE_CACHE);
    let chosen = chosen.and_then(|step| step.value.parse().ok());
    chosen.unwrap_or(USUAL_PAGE_CACHE)
}

enum Seed {
    Unneeded,
    File(String),
    Text(String),
}

struct Source {
    file: ClusterFile,
    seed: Seed,
}

impl Source {
    fn of(settings: &Settings) -> Self {
        let named = settings.steps.iter().rev();
        let named = named.filter(|step| step.topic == Topic::ClusterFile);
        let mut named = named.map(|step| step.value.as_str());
        Self {
            file: ClusterFile::sought(named.next()),
            seed: match settings.connection() {
                Connection::FromSeedFile => Seed::File(settings.seed().to_owned()),
                Connection::FromSeedString => Seed::Text(settings.seed().to_owned()),
                Connection::Unneeded | Connection::Found => Seed::Unneeded,
            },
        }
    }

    fn cluster(&self) -> Result<Cluster, String> {
        let path = self.file.path.to_string_lossy();
        let read = |path: &str| {
            fs::read_to_string(path).map_err(|error| format!("cannot read `{path}': {error}"))
        };
        let (text, origin) = match &self.seed {
            Seed::Unneeded => (read(&path)?, path.as_ref()),
            Seed::File(seed) => (read(seed)?, seed.as_str()),
            Seed::Text(text) => (text.clone(), text.as_str()),
        };
        let unreadable = |_| format!("`{origin}' holds no connection string");
        let cluster: Cluster = text.parse().map_err(unreadable)?;
        let written = match self.seed {
            Seed::Unneeded => Ok(()),
            Seed::File(_) | Seed::Text(_) => replace(&self.file.path, &described(&cluster)),
        };
        let unwritten = |error| format!("cannot write `{path}': {error}");
        written.map(|()| cluster).map_err(unwritten)
    }
}

fn watched(id: &str) -> Parent {
    let digits = id.find(|letter: char| !letter.is_ascii_digit());
    let id = &id[..digits.unwrap_or(id.len())];
    Parent::Watched(id.parse().unwrap_or(0))
}

fn refused(complaint: String) -> Stop {
    Stop::refused(format!("ERROR: {complaint}\n"))
}

fn place(name: &str, value: &str) -> LocalityEntry {
    LocalityEntry {
        key: Bytes::from(name.to_owned()),
        value: Some(Bytes::from(value.to_owned())),
    }
}

fn holds(places: &[LocalityEntry], name: &str) -> bool {
    places.iter().any(|entry| entry.key == name.as_bytes())
}

struct Chosen(Vec<Step>);

impl Chosen {
    fn networks(&self) -> Result<Vec<Subnet>, String> {
        let steps = self.0.iter();
        let steps = steps.filter(|step| step.topic == Topic::TrustedSubnet);
        let networks = steps.map(|step| step.value.parse());
        networks
            .collect::<Result<_, _>>()
            .map_err(|Malformed(reason)| reason)
    }

    fn knobs(&self) -> Vec<Knob> {
        let steps = self.0.iter();
        let steps = steps.filter(|step| matches!(step.topic, Topic::Knob | Topic::DerivedKnob));
        steps
            .map(|step| Knob {
                name: step.name.clone(),
                value: step.value.clone(),
            })
            .collect()
    }

    fn last(&self, topic: Topic) -> Option<&str> {
        let steps = self.0.iter().rev();
        let chosen = steps.filter(|step| step.topic == topic);
        let mut values = chosen.map(|step| step.value.as_str());
        values.find(|value| !value.is_empty())
    }

    fn security(&self, refresh: Duration) -> Security {
        let wishes = self.0.iter().filter_map(|step| {
            let wish = match step.topic {
                Topic::TlsCertificates => Some(Wish::Certificate),
                Topic::TlsKey => Some(Wish::Key),
                Topic::TlsAuthorities => Some(Wish::Authorities),
                Topic::TlsPassword => Some(Wish::Password),
                Topic::TlsPeers => Some(Wish::Peers),
                _ => None,
            };
            Some((wish?, step.value.as_str()))
        });
        Security {
            refresh,
            ..Security::wished(wishes)
        }
    }

    fn places(&self) -> Vec<LocalityEntry> {
        let placed = self.0.iter().filter_map(|step| match step.topic {
            Topic::Locality => Some(place(&step.name, &step.value)),
            Topic::Machine => Some(place(ZONE, &step.value)),
            Topic::Datacenter => Some(place("dcid", &step.value)),
            _ => None,
        });
        placed.collect()
    }
}

#[derive(Clone, Debug)]
pub struct Renaming {
    pub change: KeyChange,
    pub trace: Trace,
}

pub enum Errand {
    Serve(Box<Order>),
    Rename(Renaming),
    Check(Checking),
}

pub struct Checking {
    pub watch: Watch,
    pub trace: Trace,
}

impl Errand {
    pub fn read(words: Vec<String>) -> Result<Self, Stop> {
        let spoken = Spoken::heard(&words[1..]).map_err(refused)?;
        let reading = Settings::read(
            spoken.words,
            Uid::random().first as u32,
            Environment::current(),
        );
        match (reading.stop, reading.settings.figures.role) {
            (Some(stop), _) => Err(stop),
            (None, Role::ChangeClusterKey) => Self::renaming(reading.settings),
            (None, Role::ConsistencyCheck) => Self::checking(reading.settings),
            (None, _) => Order::from(words, reading.settings, spoken.company)
                .map(|order| Self::Serve(Box::new(order))),
        }
    }

    fn checking(mut settings: Settings) -> Result<Self, Stop> {
        match settings.public.is_empty() {
            true => Ok(()),
            false => Err(refused(
                "Public address cannot be specified for consistency check processes".to_owned(),
            )),
        }?;
        let source = Source::of(&settings);
        let cluster = source.cluster().map_err(refused)?;
        let further = settings.settle(Some(&cluster.key))?;
        settings.steps.extend(further);
        let trace = Trace::of(&settings);
        let chosen = Chosen(settings.steps);
        let place = own_place(&cluster);
        let tuned = Tuned::by(chosen.knobs()).map_err(|rejected| refused(rejected.to_string()))?;
        Ok(Self::Check(Checking {
            watch: Watch {
                cluster_file: source.file.path,
                place: place.ok_or_else(|| refused("no coordinator can be reached".to_owned()))?,
                security: chosen.security(tuned.tuning.certificate_refresh),
                knobs: tuned.knobs,
            },
            trace,
        }))
    }

    fn renaming(mut settings: Settings) -> Result<Self, Stop> {
        let cluster = Source::of(&settings).cluster().map_err(refused)?;
        settings.settle(Some(&cluster.key))?;
        let trace = Trace::of(&settings);
        let chosen = Chosen(settings.steps);
        Ok(Self::Rename(Renaming {
            change: KeyChange {
                folder: PathBuf::from(chosen.last(Topic::DataFolder).unwrap_or(".")),
                old: cluster.key,
                new: chosen
                    .last(Topic::NewClusterKey)
                    .unwrap_or_default()
                    .to_owned(),
            },
            trace,
        }))
    }
}

impl Order {
    fn from(words: Vec<String>, mut settings: Settings, company: Company) -> Result<Self, Stop> {
        let class = settings.steps.iter().rev();
        let class = class.filter(|step| step.topic == Topic::Class);
        let class = class
            .map(|step| step.value.as_str())
            .next()
            .unwrap_or("unset");
        let class: Class = class
            .parse()
            .map_err(|_| refused(format!("unknown process class `{class}'")))?;
        objection(&settings, class, &company)
            .map_or(Ok(()), |objection| Err(refused(objection)))?;
        settings.check_memory(page_cache(&settings.steps))?;
        let ignored = ignored(&settings.steps);
        let credentials = settings.steps.iter();
        let credentials = credentials.filter(|step| step.topic == Topic::BlobCredentials);
        let blob_credentials = credentials.map(|step| step.value.clone()).collect();
        let remarks = settings.steps.iter();
        let remarks = remarks.filter(|step| matches!(step.topic, Topic::Say | Topic::Complain));
        let remarks: Vec<Step> = remarks.cloned().collect();
        let source = Source::of(&settings);
        let cluster = source.cluster().map_err(refused)?;
        let further = settings.settle(Some(&cluster.key))?;
        settings.steps.extend(further);
        let trace = Trace::of(&settings);
        let chosen = Chosen(settings.steps);
        let seats = Seats::read(&settings.public, &settings.listened, &cluster).map_err(refused)?;
        let mut places = chosen.places();
        let zone = places.iter().find(|entry| entry.key == ZONE.as_bytes());
        let zone = zone.and_then(|entry| entry.value.clone());
        let known = MachineId::known();
        let machine = zone.unwrap_or_else(|| known.id().to_string().into());
        [MACHINE, ZONE].iter().for_each(|name| {
            if !holds(&places, name) {
                places.push(LocalityEntry {
                    key: Bytes::from(name.to_string()),
                    value: Some(machine.clone()),
                });
            }
        });
        let tuned = Tuned::by(chosen.knobs()).map_err(|rejected| refused(rejected.to_string()))?;
        let folder = |topic, usual: &str| PathBuf::from(chosen.last(topic).unwrap_or(usual));
        Ok(Self {
            words,
            cluster_file: source.file.path,
            cluster,
            seats,
            data_folder: folder(Topic::DataFolder, "."),
            trace,
            memory: settings.figures.memory,
            parent: chosen
                .last(Topic::Parent)
                .map_or(Parent::Unwatched, watched),
            mount: chosen
                .last(Topic::FileSystem)
                .filter(|path| !path.is_empty())
                .map_or(Ok(Mount::Any), Mount::at)
                .map_err(refused)?,
            programs: chosen
                .last(Topic::AllowedPrograms)
                .unwrap_or_default()
                .to_owned(),
            class,
            company,
            places,
            machine: known,
            security: chosen.security(tuned.tuning.certificate_refresh),
            access: tuned.tuning.access.rules(
                chosen.networks().map_err(refused)?,
                chosen
                    .last(Topic::PublicKeyFile)
                    .filter(|path| !path.is_empty())
                    .map(PathBuf::from),
            ),
            tuned,
            ignored,
            blob_credentials,
            remarks,
        })
    }
}
