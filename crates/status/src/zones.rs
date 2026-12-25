use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use crustacean_runtime::coded;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub zone: Bytes,
    pub datacenter: Option<Bytes>,
}

coded!(Candidate { zone, datacenter });

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Region {
    pub datacenter: Bytes,
    pub priority: i32,
    pub satellite_copies: i32,
    pub satellites: Vec<Bytes>,
}

coded!(Region {
    datacenter,
    priority,
    satellite_copies,
    satellites
});

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Redundancy {
    pub storage_copies: i32,
    pub log_copies: i32,
    pub remote_log_copies: i32,
    pub usable_regions: i32,
    pub regions: Vec<Region>,
}

coded!(Redundancy {
    storage_copies,
    log_copies,
    remote_log_copies,
    usable_regions,
    regions
});

struct Zones<'a> {
    everywhere: BTreeSet<&'a Bytes>,
    by_datacenter: BTreeMap<&'a Bytes, BTreeSet<&'a Bytes>>,
}

impl<'a> FromIterator<&'a Candidate> for Zones<'a> {
    fn from_iter<I: IntoIterator<Item = &'a Candidate>>(candidates: I) -> Self {
        candidates.into_iter().fold(
            Self {
                everywhere: BTreeSet::new(),
                by_datacenter: BTreeMap::new(),
            },
            |mut zones, candidate| {
                zones.everywhere.insert(&candidate.zone);
                candidate.datacenter.iter().for_each(|datacenter| {
                    zones
                        .by_datacenter
                        .entry(datacenter)
                        .or_default()
                        .insert(&candidate.zone);
                });
                zones
            },
        )
    }
}

impl Zones<'_> {
    fn within(&self, datacenter: &Bytes) -> i32 {
        self.by_datacenter
            .get(datacenter)
            .map_or(0, |zones| zones.len() as i32)
    }
}

impl Redundancy {
    fn most_copies(&self) -> i32 {
        self.remote_log_copies
            .max(self.log_copies)
            .max(self.storage_copies)
    }

    fn spare_in(&self, region: &Region, zones: &Zones<'_>) -> i32 {
        let spare = zones.within(&region.datacenter) - self.most_copies();
        match (region.satellite_copies, self.usable_regions) {
            (1.., 2..) => {
                let satellites: i32 = region.satellites.iter().map(|dc| zones.within(dc)).sum();
                spare.min(satellites - region.satellite_copies)
            }
            _ => spare,
        }
    }

    pub fn spare_log_zones(&self, candidates: &[Candidate]) -> i32 {
        let zones: Zones<'_> = candidates.iter().collect();
        match self.regions.as_slice() {
            [] => zones.everywhere.len() as i32 - self.log_copies.max(self.storage_copies),
            regions => {
                let spare: Vec<i32> = regions
                    .iter()
                    .filter(|region| region.priority >= 0)
                    .map(|region| self.spare_in(region, &zones))
                    .collect();
                let whole_region = match spare.iter().filter(|spare| **spare >= 0).count() {
                    2.. => 1,
                    _ => 0,
                };
                spare.into_iter().fold(0, i32::max) + whole_region
            }
        }
    }
}
