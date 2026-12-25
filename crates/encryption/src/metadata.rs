use bytes::Bytes;
use crustacean_core::chained::{ChainedMap, ChainedSet};

use crate::key::DomainId;

#[derive(Clone, Debug, PartialEq)]
pub struct Metadata {
    pub domain: DomainId,
    pub base: Option<Bytes>,
    pub partitions: Vec<Bytes>,
    pub refresh_at: f64,
    pub expire_at: f64,
}

impl Metadata {
    pub fn ends_before(&self, moment: f64) -> bool {
        moment > self.expire_at || moment > self.refresh_at
    }
}

struct Kept {
    metadata: Metadata,
    since: u64,
}

pub struct SortedMetadata {
    pub hits: Vec<Metadata>,
    pub missing: Vec<DomainId>,
}

#[derive(Default)]
pub struct MetadataCache(ChainedMap<DomainId, Kept>);

impl MetadataCache {
    pub fn sort(&self, wanted: &ChainedSet<DomainId>, now: f64, lifetime: i64) -> SortedMetadata {
        let sorted = SortedMetadata {
            hits: Vec::new(),
            missing: Vec::new(),
        };
        wanted.keys().fold(sorted, |mut sorted, domain| {
            match self.usable(domain, now, lifetime) {
                Some(metadata) => sorted.hits.push(metadata.clone()),
                None => sorted.missing.push(*domain),
            }
            sorted
        })
    }

    pub fn remember(&mut self, metadata: Metadata, now: f64) {
        let since = now as u64;
        self.0.insert(metadata.domain, Kept { metadata, since });
    }

    pub fn iter(&self) -> impl Iterator<Item = &Metadata> {
        self.0.iter().map(|(_, kept)| &kept.metadata)
    }

    pub fn discard_lasting_until(&mut self, moment: f64) {
        let lasting: Vec<DomainId> = self
            .iter()
            .filter(|metadata| metadata.expire_at >= moment)
            .map(|metadata| metadata.domain)
            .collect();
        lasting.iter().for_each(|domain| {
            self.0.remove(domain);
        });
    }

    fn usable(&self, domain: &DomainId, now: f64, lifetime: i64) -> Option<&Metadata> {
        self.0
            .get(domain)
            .filter(|kept| now - (kept.since as f64) < lifetime as f64)
            .map(|kept| &kept.metadata)
            .filter(|metadata| now <= metadata.expire_at)
    }
}
