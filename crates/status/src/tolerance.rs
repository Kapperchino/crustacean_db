use std::collections::BTreeMap;

use bytes::Bytes;
use crustacean_runtime::{codec::Coded, coded, fault::Fault};

use crate::json::Object;

const NONE: i32 = -1;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Address(pub Bytes);

impl Coded for Address {
    fn write(&self, output: &mut Vec<u8>) {
        self.0.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Bytes::read(input).map(Self)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Placement {
    pub address: Address,
    pub zone: Bytes,
}

coded!(Placement { address, zone });

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Maintenance {
    Underway,
    Finished,
}

impl Coded for Maintenance {
    fn write(&self, output: &mut Vec<u8>) {
        (*self == Self::Underway).write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        bool::read(input).map(|underway| match underway {
            true => Self::Underway,
            false => Self::Finished,
        })
    }
}

impl Maintenance {
    fn zones(self) -> i32 {
        match self {
            Self::Underway => 1,
            Self::Finished => 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Allowance {
    pub data: i32,
    pub availability: i32,
}

coded!(Allowance { data, availability });

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Circumstances {
    pub configured: Allowance,
    pub maintenance: Maintenance,
    pub coordinators: i32,
    pub reachable_coordinators: Vec<Address>,
    pub workers: Vec<Placement>,
    pub spare_log_zones: i32,
    pub replicas_remaining: i32,
    pub log_tolerance: i32,
}

coded!(Circumstances {
    configured,
    maintenance,
    coordinators,
    reachable_coordinators,
    workers,
    spare_log_zones,
    replicas_remaining,
    log_tolerance
});

impl Circumstances {
    fn coordinators_by_zone(&self) -> Vec<i32> {
        let zones: BTreeMap<&Address, &Bytes> = self
            .workers
            .iter()
            .map(|worker| (&worker.address, &worker.zone))
            .collect();
        let mut counts = BTreeMap::new();
        self.reachable_coordinators
            .iter()
            .map(|address| zones.get(address).map_or(&[][..], |zone| zone))
            .for_each(|zone| *counts.entry(zone).or_insert(0) += 1);
        let mut counts: Vec<i32> = counts.into_values().collect();
        counts.sort_unstable_by(|left, right| right.cmp(left));
        counts
    }

    fn coordinator_zones(&self) -> i32 {
        let spare = (self.coordinators - 1) / 2;
        self.coordinators_by_zone()
            .into_iter()
            .scan(0, |lost, count| {
                *lost += count;
                Some(*lost)
            })
            .take_while(|lost| *lost <= spare)
            .count() as i32
    }

    fn without_losing_data(&self) -> i32 {
        let replicas = match self.replicas_remaining {
            ..0 => i32::MAX,
            remaining => remaining - 1,
        };
        (self.configured.data - self.maintenance.zones())
            .min(self.coordinator_zones())
            .min(replicas)
            .min(self.log_tolerance)
            .max(NONE)
    }

    pub fn describe(&self) -> Object {
        let data = self.without_losing_data();
        let availability = (self.configured.availability - self.maintenance.zones())
            .min(self.spare_log_zones)
            .min(data)
            .max(NONE);
        Object::default()
            .with("max_zone_failures_without_losing_data", data)
            .with(
                "max_zone_failures_without_losing_availability",
                availability,
            )
    }
}
