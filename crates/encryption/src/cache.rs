use crustacean_core::chained::{ChainedMap, ChainedSet, Scatter};

use crate::key::{DatedKey, DomainId, KeyAddress};

pub struct SortedKeys<T> {
    pub hits: Vec<DatedKey>,
    pub missing: ChainedSet<T>,
}

#[derive(Default)]
pub struct KeyCache {
    latest: ChainedMap<DomainId, DatedKey>,
    known: ChainedMap<KeyAddress, DatedKey>,
}

impl KeyCache {
    pub fn sort_known(&self, wanted: &ChainedSet<KeyAddress>, now: f64) -> SortedKeys<KeyAddress> {
        sort(wanted, |address| {
            self.known
                .get(address)
                .filter(|dated| !dated.validity.is_expired(now))
        })
    }

    pub fn sort_latest(&self, wanted: &ChainedSet<DomainId>, now: f64) -> SortedKeys<DomainId> {
        sort(wanted, |domain| {
            self.latest
                .get(domain)
                .filter(|dated| !dated.validity.is_stale(now) && !dated.validity.is_expired(now))
        })
    }

    pub fn has_latest(&self, domain: &DomainId) -> bool {
        self.latest.contains(domain)
    }

    pub fn latest(&self) -> impl Iterator<Item = (&DomainId, &DatedKey)> {
        self.latest.iter()
    }

    pub fn remember_known(&mut self, dated: DatedKey) {
        self.known.insert(dated.key.address, dated);
    }

    pub fn remember_latest(&mut self, dated: DatedKey) {
        self.latest.insert(dated.key.address.domain, dated.clone());
        self.remember_known(DatedKey {
            validity: dated.validity.without_refresh(),
            ..dated
        });
    }

    pub fn discard_expired_latest(&mut self, now: f64) {
        let expired: Vec<DomainId> = self
            .latest()
            .filter(|(_, dated)| dated.validity.is_expired(now))
            .map(|(domain, _)| *domain)
            .collect();
        expired.iter().for_each(|domain| {
            self.latest.remove(domain);
        });
    }
}

fn sort<'a, T: Scatter + Copy>(
    wanted: &ChainedSet<T>,
    usable: impl Fn(&T) -> Option<&'a DatedKey>,
) -> SortedKeys<T> {
    let sorted = SortedKeys {
        hits: Vec::new(),
        missing: ChainedSet::default(),
    };
    wanted.keys().fold(sorted, |mut sorted, item| {
        match usable(item) {
            Some(dated) => sorted.hits.push(dated.clone()),
            None => {
                sorted.missing.insert(*item, ());
            }
        }
        sorted
    })
}
