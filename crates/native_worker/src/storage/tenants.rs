use std::{cell::RefCell, collections::BTreeMap, ops::RangeInclusive};

use bytes::Bytes;
use crustacean_core::version::Version;
use crustacean_runtime::{promise::Promised, trigger::Trigger};
use crustacean_tenancy::{entry::Latch, stored::storable};
use crustacean_wire::table;

table!(StoredTenant = 3253114 => { latch: Latch });

impl StoredTenant {
    pub fn encoded(&self) -> Bytes {
        storable(self)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Edition {
    version: Version,
    latch: Option<Latch>,
}

#[derive(Default)]
pub struct Tenants {
    editions: RefCell<BTreeMap<i64, Vec<Edition>>>,
    removals: Trigger,
}

pub fn tenant_key(tenant: i64) -> [u8; 8] {
    tenant.to_be_bytes()
}

pub fn read_tenant(key: &[u8]) -> Option<i64> {
    key.try_into().ok().map(i64::from_be_bytes)
}

impl Tenants {
    pub fn insert(&self, version: Version, tenant: i64, latch: Latch) {
        self.change(version, tenant, Some(latch));
    }

    pub fn remove(&self, version: Version, tenant: i64) {
        self.change(version, tenant, None);
        self.removals.fire();
    }

    fn change(&self, version: Version, tenant: i64, latch: Option<Latch>) {
        let mut tenants = self.editions.borrow_mut();
        let editions = tenants.entry(tenant).or_default();
        editions.push(Edition { version, latch });
    }

    pub fn latch(&self, tenant: i64, version: Version) -> Option<Latch> {
        let tenants = self.editions.borrow();
        let editions = tenants.get(&tenant)?.iter();
        let mut known = editions.rev().filter(|edition| edition.version <= version);
        known.next()?.latch
    }

    pub fn any_within(&self, ids: RangeInclusive<i64>, version: Version) -> bool {
        let tenants = self.editions.borrow();
        let within: Vec<i64> = tenants.range(ids).map(|(tenant, _)| *tenant).collect();
        within
            .into_iter()
            .any(|tenant| self.latch(tenant, version).is_some())
    }

    pub fn next_removal(&self) -> Promised<()> {
        self.removals.next()
    }

    pub fn current(&self) -> Vec<(i64, Latch)> {
        let tenants = self.editions.borrow();
        let present = tenants.iter().filter_map(|(tenant, editions)| {
            let latch = editions.last()?.latch?;
            Some((*tenant, latch))
        });
        present.collect()
    }

    pub fn forget_before(&self, version: Version) {
        self.editions.borrow_mut().retain(|_, editions| {
            let kept = editions.partition_point(|edition| edition.version <= version);
            editions.drain(..kept.saturating_sub(1));
            editions.len() > 1 || editions.iter().any(|edition| edition.latch.is_some())
        });
    }
}
