use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    tasks::TaskId,
};

use crate::{
    identity::Id,
    limits::{Bounds, Limits},
    metrics::Metrics,
    ownership::Tenure,
    survey::Reading,
    team::Team,
    tuning::Switch,
    urgency::{Cause, Motive},
};

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct TrackerTuning {
    pub limits: Limits,
    pub merging: Merging,
    pub split_writes: i64,
    pub size_granularity: i64,
    pub empty_read_penalty: i64,
    pub light_shard_writes: i64,
    pub light_shards_move: Switch,
    pub compared_shards: i32,
    pub region_check_rate: i32,
    pub regions: i32,
    pub relief_urgency: i32,
    pub encoded_locations: Switch,
    pub physical_shards: Switch,
    pub answer_time: f64,
    pub logging_interval: f64,
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Merging {
    pub most_pieces: i32,
    pub most_shards: i32,
    pub severity: i32,
    pub quiet_time: f64,
    pub patience: f64,
    pub earliest: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Novelty {
    Known,
    New,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Residence {
    Stays,
    MustLeave,
}

#[derive(Clone, Debug)]
pub struct HotRange {
    pub keys: KeyRange,
    pub density: f64,
    pub bandwidth: f64,
}

#[derive(Clone, Debug)]
pub struct Wish<'a> {
    pub keys: &'a KeyRange,
    pub motive: Motive,
    pub cause: Cause,
}

#[derive(Clone, Copy, Debug)]
pub struct ShardTasks {
    pub watching: TaskId,
    pub measuring: TaskId,
    pub checking: Option<TaskId>,
}

pub struct Change<'a> {
    pub keys: &'a KeyRange,
    pub new: Metrics,
    pub old: Metrics,
    pub novelty: Novelty,
}

pub trait Territory: Host {
    fn tuning(&self) -> &TrackerTuning;
    fn random_id(&self) -> Id;

    fn is_withdrawn(&self) -> bool;
    fn is_open(&self) -> bool;
    fn open(&self);
    fn opening(&self) -> Operation<()>;
    fn admit_requests(&self);

    fn shard_size(&self) -> Option<i64>;
    fn resize(&self, bytes: i64);
    fn resizing(&self) -> Operation<()>;

    fn lacks_healthy_teams(&self) -> bool;
    fn healthy_teams_change(&self) -> Operation<()>;

    fn read_metrics(&self, keys: &KeyRange, bounds: &Bounds, pieces: i32) -> Operation<Reading>;
    fn split_points(
        &self,
        keys: &KeyRange,
        limit: &Metrics,
        estimate: &Metrics,
    ) -> Operation<Vec<Bytes>>;
    fn hot_ranges(&self, keys: &KeyRange) -> Operation<Vec<HotRange>>;

    fn relocate(&self, wish: Wish);
    fn fail(&self, fault: Fault);
    fn define(&self, shard: &KeyRange);
    fn shards_of(&self, team: &Team) -> Vec<KeyRange>;
    fn tenure(&self, keys: &KeyRange) -> Tenure;
    fn residence(&self, change: Change) -> Residence;

    fn configured(&self, key: &Bytes) -> KeyRange;
    fn configured_starts(&self) -> Vec<Bytes>;
    fn share_tenant(&self, shard: &KeyRange, neighbour: &KeyRange) -> bool;

    fn adopt(&self, shard: &KeyRange, tasks: ShardTasks);
}
