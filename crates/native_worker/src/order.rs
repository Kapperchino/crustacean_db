use std::{fs, path::PathBuf, time::Duration};

use bytes::Bytes;
use crustacean_core::address::Address;
use crustacean_event_log::format::Format;
use crustacean_launch::{
    settings::{Environment, Settings, Step, Topic},
    stop::Stop,
};
use crustacean_native_network::cluster::Cluster;
use crustacean_tls::settings::{Settings as Security, Wish};
use crustacean_wire::{interface::common::LocalityEntry, uid::Uid};

use crate::{
    class::Class,
    machine::MachineId,
    suitability::{Company, Spoken, ignored, objection},
    tuning::{Knob, Tuned},
};

const PAGE_CACHE: &str = "page_cache_4k";
const USUAL_PAGE_CACHE: i64 = 2 << 30;
const ZONE: &str = "zoneid";
const MACHINE: &str = "machineid";
const USUAL_CLUSTER_FILE: &str = "fdb.cluster";

#[derive(Clone, Debug)]
pub struct Order {
    pub words: Vec<String>,
    pub cluster_file: PathBuf,
    pub cluster: Cluster,
    pub address: Address,
    pub data_folder: PathBuf,
    pub log_folder: PathBuf,
    pub log_group: String,
    pub log_size: u64,
    pub log_total: u64,
    pub memory: u64,
    pub programs: String,
    pub class: Class,
    pub company: Company,
    pub places: Vec<LocalityEntry>,
    pub machine: MachineId,
    pub tuned: Tuned,
    pub security: Security,
    pub format: Format,
    pub ignored: Vec<Step>,
    pub remarks: Vec<Step>,
}

fn page_cache(steps: &[Step]) -> i64 {
    let mut chosen = steps.iter().rev();
    let chosen = chosen.find(|step| step.name == PAGE_CACHE);
    let chosen = chosen.and_then(|step| step.value.parse().ok());
    chosen.unwrap_or(USUAL_PAGE_CACHE)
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

impl Order {
    pub fn read(words: Vec<String>) -> Result<Self, Stop> {
        let spoken = Spoken::heard(&words[1..]).map_err(refused)?;
        let reading = Settings::read(
            spoken.words,
            Uid::random().first as u32,
            Environment::current(),
        );
        match reading.stop {
            Some(stop) => Err(stop),
            None => Self::from(words, reading.settings, spoken.company),
        }
    }

    fn from(words: Vec<String>, settings: Settings, company: Company) -> Result<Self, Stop> {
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
        let remarks = settings.steps.iter();
        let remarks = remarks.filter(|step| matches!(step.topic, Topic::Say | Topic::Complain));
        let remarks: Vec<Step> = remarks.cloned().collect();
        let chosen = Chosen(settings.steps);
        let cluster_file = chosen
            .last(Topic::ClusterFile)
            .unwrap_or(USUAL_CLUSTER_FILE);
        let text = fs::read_to_string(cluster_file)
            .map_err(|error| refused(format!("cannot read `{cluster_file}': {error}")))?;
        let cluster = text
            .parse()
            .map_err(|_| refused(format!("`{cluster_file}' holds no connection string")))?;
        let public = settings.public.first().map(String::as_str);
        let address = public.and_then(|address| address.parse().ok());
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
            cluster_file: PathBuf::from(cluster_file),
            cluster,
            address: address
                .ok_or_else(|| refused("a worker needs one public address (-p)".into()))?,
            data_folder: folder(Topic::DataFolder, "."),
            log_folder: folder(Topic::LogFolder, "."),
            log_group: chosen.last(Topic::LogGroup).unwrap_or("default").to_owned(),
            log_size: settings.figures.log_size,
            log_total: settings.figures.log_total,
            memory: settings.figures.memory,
            programs: chosen
                .last(Topic::AllowedPrograms)
                .unwrap_or_default()
                .to_owned(),
            class,
            company,
            places,
            machine: known,
            security: chosen.security(tuned.tuning.certificate_refresh),
            tuned,
            format: match chosen.last(Topic::TraceFormat) {
                Some("json") => Format::Json,
                _ => Format::Xml,
            },
            ignored,
            remarks,
        })
    }
}
