use std::cell::RefCell;

use bytes::{Buf, Bytes};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Host};
use crustacean_special_keys::health::{
    Aggregate, Batches, Extent, Health, LogHealth, StorageHealth, Strain,
};
use crustacean_wire::{
    domain::Flag,
    interface::{proxy::HealthMetricsRequest, ratekeeper::HealthMetrics},
    streaming::Streamed,
};

use crate::{
    database::NativeDatabase,
    errands::{Counter, ask_proxy},
    proxies::grv,
};

struct Known {
    health: Health,
    extent: Extent,
    time: f64,
}

#[derive(Default)]
pub struct Checkup(RefCell<Option<Known>>);

impl Checkup {
    fn recall(&self, extent: Extent, oldest: f64) -> Option<Health> {
        let known = self.0.borrow();
        let known = known.as_ref().filter(|known| known.time > oldest);
        known
            .filter(|known| [extent, Extent::EveryProcess].contains(&known.extent))
            .map(|known| known.health.clone())
    }
}

const VERSION: usize = 8;
const UNREADABLE: Fault = Fault::genuine(ErrorCode::SERIALIZATION_FAILED);

fn metrics(mut serialized: Bytes) -> Result<HealthMetrics, Fault> {
    serialized.advance(VERSION.min(serialized.len()));
    HealthMetrics::parse(serialized).map_err(|_| UNREADABLE)
}

fn health(metrics: &HealthMetrics) -> Health {
    let storage = metrics.storage.iter().map(|known| StorageHealth {
        id: known.server,
        queue: known.health.storage_queue,
        durability_lag: known.health.durability_lag,
        disk_usage: known.health.disk_usage,
        processor_usage: known.health.cpu_usage,
    });
    let logs = metrics.log_queues.iter().map(|known| LogHealth {
        id: known.log,
        queue: known.bytes,
    });
    Health {
        aggregate: Aggregate {
            batches: match metrics.batch_limited {
                Flag::On => Batches::Limited,
                Flag::Off => Batches::Unlimited,
            },
            rate_limit: metrics.tps_limit,
            durability_lag: Strain {
                worst: metrics.worst_storage_durability_lag,
                limiting: metrics.limiting_storage_durability_lag,
            },
            storage_queue: Strain {
                worst: metrics.worst_storage_queue,
                limiting: metrics.limiting_storage_queue,
            },
            worst_log_queue: metrics.worst_log_queue,
        },
        logs: logs.collect(),
        storages: storage.collect(),
    }
}

async fn examined(database: &NativeDatabase, extent: Extent) -> Result<Health, Fault> {
    let detailed = match extent {
        Extent::Aggregate => Flag::Off,
        Extent::EveryProcess => Flag::On,
    };
    let request = move |reply| HealthMetricsRequest { reply, detailed };
    let asked = ask_proxy(database, Counter::Versions, grv::HEALTH, request).await?;
    let health = health(&metrics(asked.serialized.clone())?);
    let Checkup(known) = database.checkup();
    known.replace(Some(Known {
        health: health.clone(),
        extent,
        time: database.host().now(),
    }));
    Ok(health)
}

pub async fn health_of(database: NativeDatabase, extent: Extent) -> Result<Health, Fault> {
    let oldest = database.host().now() - database.tuning().checkup_interval;
    match database.checkup().recall(extent, oldest) {
        Some(health) => Ok(health),
        None => examined(&database, extent).await,
    }
}
