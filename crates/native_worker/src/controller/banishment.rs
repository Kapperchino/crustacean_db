use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_core::address::{Address, Contact};
use crustacean_management::exclusion::{Exclusion, LOCALITY, Verdict, covers};
use crustacean_native_database::blueprint::Plan;
use crustacean_runtime::host::Host;
use crustacean_wire::interface::common::{LocalityData, LocalityEntry};

const CONFIGURATION: &[u8] = b"\xff/conf/";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Banishment {
    pub servers: BTreeSet<Exclusion>,
    pub localities: BTreeSet<Bytes>,
}

fn names<'a>(plan: &'a Plan, list: &str) -> impl Iterator<Item = Bytes> + use<'a> {
    let prefix = [CONFIGURATION, list.as_bytes(), b"/"].concat();
    let rows = plan.rows().keys();
    rows.filter_map(move |key| key.starts_with(&prefix).then(|| key.slice(prefix.len()..)))
}

fn described(entry: &LocalityEntry) -> Option<Bytes> {
    let value = entry.value.as_ref()?;
    Some([LOCALITY, &entry.key, b":", value].concat().into())
}

impl Banishment {
    pub fn declared(host: &impl Host, plan: &Plan) -> Self {
        let servers = Verdict::EVERY.into_iter();
        let localities = Verdict::EVERY.into_iter();
        Self {
            servers: servers
                .flat_map(|verdict| names(plan, verdict.servers()))
                .map(|name| Exclusion::parse(host, &name))
                .filter(Exclusion::is_valid)
                .collect(),
            localities: localities
                .flat_map(|verdict| names(plan, verdict.localities()))
                .collect(),
        }
    }

    pub fn names_address(&self, address: &Address) -> bool {
        covers(&self.servers, address)
    }

    pub fn names_locality(&self, locality: &LocalityData) -> bool {
        let described = locality.entries.iter().filter_map(described);
        described
            .into_iter()
            .any(|name| self.localities.contains(&name))
    }

    pub fn names_worker(&self, contact: &Contact, locality: &LocalityData) -> bool {
        let addresses = [Some(contact.primary), contact.secondary];
        addresses
            .iter()
            .flatten()
            .any(|address| self.names_address(address))
            || self.names_locality(locality)
    }
}
