use std::collections::BTreeMap;

use crate::uid::Uid;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
#[repr(C)]
pub struct StorageHealth {
    pub queue: i64,
    pub durability_lag: i64,
    pub disk_usage: f64,
    pub processor_usage: f64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct WorstHealth {
    pub storage_queue: i64,
    pub limiting_storage_queue: i64,
    pub durability_lag: i64,
    pub limiting_durability_lag: i64,
    pub log_queue: i64,
}

#[derive(Clone, Debug, Default)]
pub struct Health {
    pub worst: WorstHealth,
    pub storage: BTreeMap<Uid, StorageHealth>,
    pub log_queues: BTreeMap<Uid, i64>,
}

impl Health {
    pub fn summary(&self) -> Self {
        Self {
            worst: self.worst,
            ..Self::default()
        }
    }
}
