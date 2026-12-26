use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_core::chained::{ChainedMap, ChainedSet};
use crustacean_runtime::fault::Fault;

const PREFIX: usize = size_of::<i64>();

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Prefix([u8; PREFIX]);

impl From<i64> for Prefix {
    fn from(id: i64) -> Self {
        Self(id.to_be_bytes())
    }
}

impl Prefix {
    fn id(self) -> i64 {
        i64::from_be_bytes(self.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entrant {
    pub id: i64,
    pub group: Option<Bytes>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Novelty {
    Known,
    New,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Quota {
    pub group: Bytes,
    pub bytes: i64,
}

pub struct Allowance {
    pub quota: i64,
    pub usage: i64,
    tenants: ChainedSet<i64>,
}

impl Default for Allowance {
    fn default() -> Self {
        Self {
            quota: i64::MAX,
            usage: 0,
            tenants: ChainedSet::default(),
        }
    }
}

pub struct Roll {
    generation: u64,
    tenants: BTreeMap<Prefix, u64>,
    groups: ChainedMap<Bytes, Allowance>,
}

impl Roll {
    pub fn begun(generation: u64) -> Self {
        Self {
            generation,
            tenants: BTreeMap::new(),
            groups: ChainedMap::default(),
        }
    }

    pub fn enter(&mut self, entrant: &Entrant) -> Result<(), Fault> {
        let known = self.tenants.insert(entrant.id.into(), self.generation);
        entrant.group.iter().for_each(|group| {
            let tenants = &mut self.allowance(group).tenants;
            tenants.insert(entrant.id, ());
        });
        match known {
            None => Ok(()),
            Some(_) => Err(Fault::violated("a tenant enters the cache once")),
        }
    }

    pub fn start_sweep(&mut self) {
        self.generation += 1;
    }

    pub fn meet(&mut self, entrant: &Entrant) -> Result<Novelty, Fault> {
        match self.tenants.get_mut(&entrant.id.into()) {
            Some(seen) => {
                *seen = self.generation;
                Ok(Novelty::Known)
            }
            None => self.enter(entrant).map(|()| Novelty::New),
        }
    }

    pub fn finish_sweep(&mut self) -> usize {
        let before = self.tenants.len();
        let generation = self.generation;
        self.tenants.retain(|_, seen| *seen == generation);
        before - self.tenants.len()
    }

    pub fn owner(&self, key: &[u8]) -> Option<i64> {
        key.first_chunk()
            .map(|prefix| Prefix(*prefix))
            .filter(|prefix| self.tenants.contains_key(prefix))
            .map(Prefix::id)
    }

    pub fn groups(&self) -> Vec<Bytes> {
        self.groups.keys().cloned().collect()
    }

    pub fn tenants_of(&self, group: &Bytes) -> Vec<i64> {
        self.groups
            .get(group)
            .into_iter()
            .flat_map(|allowance| allowance.tenants.keys().copied())
            .collect()
    }

    pub fn allowance(&mut self, group: &Bytes) -> &mut Allowance {
        if !self.groups.contains(group) {
            self.groups.insert(group.clone(), Allowance::default());
        }
        self.groups
            .get_mut(group)
            .expect("the group was just entered")
    }

    pub fn forget(&mut self, group: &Bytes, tenant: i64) {
        self.allowance(group).tenants.remove(&tenant);
    }

    pub fn allot(&mut self, quotas: Vec<Quota>) {
        self.groups().iter().for_each(|group| {
            self.allowance(group).quota = i64::MAX;
        });
        quotas.into_iter().for_each(|Quota { group, bytes }| {
            self.allowance(&group).quota = bytes;
        });
    }

    pub fn over_quota(&self) -> Vec<i64> {
        self.groups
            .iter()
            .filter(|(_, allowance)| allowance.usage > allowance.quota)
            .flat_map(|(_, allowance)| allowance.tenants.keys().copied())
            .collect()
    }

    pub fn description(&self) -> Bytes {
        let spelled = |prefix: &Prefix| {
            let id = format!("ID: {} Prefix: ", prefix.id());
            [id.as_bytes(), &prefix.0].concat()
        };
        let tenants: Vec<Vec<u8>> = self.tenants.keys().map(spelled).collect();
        let start = format!("@Generation: {} ", self.generation);
        [start.into_bytes(), tenants.join(&b", "[..])]
            .concat()
            .into()
    }
}
