use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::Bound::{self, Excluded, Included, Unbounded},
};

use bytes::Bytes;

pub const PREFIX: usize = size_of::<i64>();

const BEYOND: &[u8] = b"\x80";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TenantLock {
    Open,
    Restricted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TenantEntry {
    pub id: i64,
    pub name: Bytes,
    pub lock: TenantLock,
    pub stored: Bytes,
}

pub fn owner(key: &[u8]) -> Option<i64> {
    key.first_chunk()
        .map(|prefix| i64::from_be_bytes(*prefix))
        .filter(|id| *id >= 0)
}

pub fn first_id(key: &[u8]) -> Option<i64> {
    let used = key.len().min(PREFIX);
    let mut prefix = [0; PREFIX];
    prefix[..used].copy_from_slice(&key[..used]);
    let id = i64::from_be_bytes(prefix);
    match key {
        _ if key >= BEYOND => None,
        _ if key.len() > PREFIX => id.checked_add(1),
        _ => Some(id),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TenantIds {
    pub first: Option<i64>,
    pub end: Option<i64>,
}

impl TenantIds {
    fn bounds(self) -> (Bound<i64>, Bound<i64>) {
        (
            self.first.map_or(Excluded(i64::MAX), Included),
            self.end.map_or(Unbounded, Excluded),
        )
    }
}

#[derive(Default)]
pub struct Tenants {
    names: BTreeMap<i64, Bytes>,
    ids: HashMap<Bytes, i64>,
    restricted: BTreeSet<i64>,
}

impl Tenants {
    pub fn id(&self, name: &[u8]) -> Option<i64> {
        self.ids.get(name).copied()
    }

    pub fn contains(&self, id: i64) -> bool {
        self.names.contains_key(&id)
    }

    pub fn is_restricted(&self, id: i64) -> bool {
        self.restricted.contains(&id)
    }

    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    pub fn starting_at(&self, key: &[u8]) -> impl Iterator<Item = i64> {
        let bounds = TenantIds {
            first: first_id(&key[..key.len().min(PREFIX)]),
            end: None,
        }
        .bounds();
        self.names.range(bounds).map(|(id, _)| *id)
    }

    pub fn add(&mut self, entry: &TenantEntry) {
        self.names.insert(entry.id, entry.name.clone());
        self.ids.insert(entry.name.clone(), entry.id);
        match entry.lock {
            TenantLock::Open => self.restricted.remove(&entry.id),
            TenantLock::Restricted => self.restricted.insert(entry.id),
        };
    }

    pub fn remove(&mut self, ids: TenantIds) {
        let removed = self.names.extract_if(ids.bounds(), |_, _| true);
        removed.for_each(|(_, name)| {
            self.ids.remove(&name);
        });
        self.restricted
            .extract_if(ids.bounds(), |_| true)
            .for_each(drop);
    }
}
