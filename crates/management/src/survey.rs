use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use crustacean_core::address::{Address, ENCRYPTED};
use crustacean_encryption::json::Json;

use crate::{
    automatic::{self, Facts, Placement, Process, Suggestion, Wish, suggest},
    change::Tuning,
    exclusion::Exclusion,
    office::Office,
    staff::Class,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Usual {
    pub resolvers: i32,
    pub commit_proxies: i32,
    pub grv_proxies: i32,
    pub logs: i32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Advice {
    pub replication: Bytes,
    pub suggestion: Suggestion,
    pub tuning: Tuning,
}

struct Survey {
    facts: Facts,
    addresses: Vec<Address>,
}

enum Presence {
    Excluded,
    Serving { address: Address, process: Process },
}

fn members(json: &Json) -> BTreeMap<&[u8], &Json> {
    match json {
        Json::Object(members) => members
            .iter()
            .map(|member| (&member.name[..], &member.value))
            .collect(),
        _ => BTreeMap::new(),
    }
}

fn text(json: &Json, name: &str) -> Option<Bytes> {
    json.member(name)?.as_text().map(Bytes::copy_from_slice)
}

fn wish(configuration: &Json, name: &str, usual: i32) -> Wish {
    let count = |name: &str| configuration.member(name).and_then(Json::as_integer);
    match count(name) {
        Some(count) => Wish::Fixed(count),
        None => Wish::Automatic(count(&format!("auto_{name}")).unwrap_or(usual)),
    }
}

fn address(text: &[u8]) -> Option<Address> {
    let server = Exclusion::of_server(text)?;
    let is_encrypted = text.windows(4).any(|part| part == b":tls");
    Some(Address {
        flags: ENCRYPTED * u16::from(is_encrypted),
        ..server.address()
    })
}

fn presence(office: &impl Office, process: &Json) -> Option<Presence> {
    match process.member("excluded") {
        Some(Json::Boolean(true)) => Some(Presence::Excluded),
        _ => {
            let address = address(&text(process, "address")?)?;
            let source = text(process, "class_source")?;
            let class = Class::described(office, &text(process, "class_type")?, &source);
            let machine = text(process, "machine_id")?;
            Some(Presence::Serving {
                address,
                process: Process {
                    machine,
                    class: automatic::Class::from(class),
                },
            })
        }
    }
}

impl Survey {
    fn read(office: &impl Office, status: &Json, usual: &Usual) -> Option<Self> {
        let cluster = status.member("cluster")?;
        let configuration = cluster.member("configuration")?;
        let machines = members(cluster.member("machines")?);
        let datacenters: BTreeSet<Bytes> = machines
            .values()
            .filter_map(|machine| text(machine, "datacenter_id"))
            .collect();
        let processes = members(cluster.member("processes")?);
        let found = processes.values().map(|process| presence(office, process));
        let found = found.collect::<Option<Vec<_>>>()?;
        let serving = found.into_iter().filter_map(|presence| match presence {
            Presence::Excluded => None,
            Presence::Serving { address, process } => Some((address, process)),
        });
        let (addresses, processes) = serving.unzip();
        Some(Self {
            facts: Facts {
                replication: text(configuration.member("redundancy")?, "factor")?,
                machines: machines.len() as i32,
                datacenters: datacenters.len(),
                processes,
                resolvers: wish(configuration, "resolvers", usual.resolvers),
                commit_proxies: wish(configuration, "commit_proxies", usual.commit_proxies),
                grv_proxies: wish(configuration, "grv_proxies", usual.grv_proxies),
                logs: wish(configuration, "logs", usual.logs),
            },
            addresses,
        })
    }

    fn tuning(&self, suggestion: &Suggestion) -> Tuning {
        let classes = suggestion.placements.iter();
        let classes = classes.map(|placement| match placement {
            Placement::Released(index) => (self.addresses[*index], Class::FREE),
            Placement::Transaction(index) => (self.addresses[*index], Class::DRAFTED),
        });
        let is_changed = suggestion.replication != self.facts.replication;
        Tuning {
            classes: classes.collect(),
            replication: is_changed.then(|| suggestion.replication.clone()),
            logs: suggestion.logs,
            commit_proxies: suggestion.commit_proxies,
            grv_proxies: suggestion.grv_proxies,
            resolvers: suggestion.resolvers,
        }
    }
}

pub fn advise(office: &impl Office, status: &Json, usual: &Usual) -> Option<Advice> {
    let survey = Survey::read(office, status, usual)?;
    let suggestion = suggest(&survey.facts)?;
    Some(Advice {
        tuning: survey.tuning(&suggestion),
        replication: survey.facts.replication,
        suggestion,
    })
}
