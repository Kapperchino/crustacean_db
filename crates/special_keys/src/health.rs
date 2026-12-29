use bytes::Bytes;
use crustacean_backup::database::Row;
use crustacean_core::{key::KeyRange, number::General};
use crustacean_runtime::fault::Fault;
use crustacean_wire::uid::Uid;

use crate::session::Session;

const AGGREGATE: &[u8] = b"\xff\xff/metrics/health/aggregate";
const LOGS: &[u8] = b"\xff\xff/metrics/health/log/";
const STORAGES: &[u8] = b"\xff\xff/metrics/health/storage/";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Extent {
    Aggregate,
    EveryProcess,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Batches {
    Limited,
    Unlimited,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Strain {
    pub worst: i64,
    pub limiting: i64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Aggregate {
    pub batches: Batches,
    pub rate_limit: f64,
    pub durability_lag: Strain,
    pub storage_queue: Strain,
    pub worst_log_queue: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogHealth {
    pub id: Uid,
    pub queue: i64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct StorageHealth {
    pub id: Uid,
    pub durability_lag: i64,
    pub queue: i64,
    pub processor_usage: f64,
    pub disk_usage: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Health {
    pub aggregate: Aggregate,
    pub logs: Vec<LogHealth>,
    pub storages: Vec<StorageHealth>,
}

impl Aggregate {
    fn row(&self) -> Row {
        let value = format!(
            r#"{{"batch_limited":{},"limiting_storage_durability_lag":{},"limiting_storage_queue":{},"tps_limit":{},"worst_log_queue":{},"worst_storage_durability_lag":{},"worst_storage_queue":{}}}"#,
            self.batches == Batches::Limited,
            self.durability_lag.limiting,
            self.storage_queue.limiting,
            General::exact(self.rate_limit),
            self.worst_log_queue,
            self.durability_lag.worst,
            self.storage_queue.worst,
        );
        Row {
            key: Bytes::from_static(AGGREGATE),
            value: value.into(),
        }
    }
}

fn of_process(prefix: &[u8], id: Uid) -> Bytes {
    let name = format!("{:016x}{:016x}", id.first, id.second);
    [prefix, name.as_bytes()].concat().into()
}

impl From<&LogHealth> for Row {
    fn from(log: &LogHealth) -> Self {
        Self {
            key: of_process(LOGS, log.id),
            value: format!(r#"{{"log_queue":{}}}"#, log.queue).into(),
        }
    }
}

impl From<&StorageHealth> for Row {
    fn from(storage: &StorageHealth) -> Self {
        Self {
            key: of_process(STORAGES, storage.id),
            value: format!(
                r#"{{"cpu_usage":{},"disk_usage":{},"storage_durability_lag":{},"storage_queue":{}}}"#,
                General::exact(storage.processor_usage),
                General::exact(storage.disk_usage),
                storage.durability_lag,
                storage.queue,
            )
            .into(),
        }
    }
}

impl Health {
    fn rows(&self, range: &KeyRange) -> Vec<Row> {
        let aggregate =
            Some(self.aggregate.row()).filter(|_| self.aggregate.durability_lag.worst != 0);
        let processes = self
            .logs
            .iter()
            .map(Row::from)
            .chain(self.storages.iter().map(Row::from));
        aggregate
            .into_iter()
            .chain(processes)
            .filter(|row| range.contains(&row.key))
            .collect()
    }
}

fn extent(range: &KeyRange) -> Extent {
    let is_detailed = [LOGS, STORAGES]
        .map(|prefix| KeyRange::starting_with(Bytes::from_static(prefix)))
        .iter()
        .any(|processes| range.begin() < processes.end() && processes.begin() < range.end());
    match is_detailed {
        true => Extent::EveryProcess,
        false => Extent::Aggregate,
    }
}

pub async fn read(session: &impl Session, range: &KeyRange) -> Result<Vec<Row>, Fault> {
    let health = session.health(extent(range)).await?;
    Ok(health.map_or_else(Vec::new, |health| health.rows(range)))
}
