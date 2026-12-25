use std::{ffi::CStr, rc::Rc};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    event::Value,
    host::{Host, Operation},
};

use crate::{
    identity::Id,
    metrics::Metrics,
    team::Team,
    tuning::{Switch, Tuning},
    urgency::{Cause, Condition, Motive},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum InFlight {
    Ignored,
    Counted,
}

pub trait Party: Clone + 'static {
    fn servers(&self) -> Rc<[Id]>;
    fn is_healthy(&self) -> bool;
    fn space_ratio(&self) -> f64;
    fn add_data_in_flight(&self, bytes: i64);
    fn add_reads_in_flight(&self, load: i64);
    fn load_bytes(&self, in_flight: InFlight) -> i64;
    fn read_load(&self, in_flight: InFlight) -> f64;
    fn refresh(&self) -> Operation<()>;
    fn description(&self) -> String;
}

pub trait Note: 'static {
    fn add(&mut self, name: &'static CStr, value: Value);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Selection {
    Any,
    CompleteSources,
    TrueBest,
}

#[derive(Clone, Debug)]
pub struct Search {
    pub selection: Selection,
    pub least_filled: Switch,
    pub least_read: Switch,
    pub holding_shards: Switch,
    pub within_shard_limit: Switch,
    pub balancing_reads: Switch,
    pub storage_queue_aware: Switch,
    pub best_if_moved_out: Switch,
    pub penalty: f64,
    pub keys: Option<KeyRange>,
    pub sources: Rc<[Id]>,
    pub complete_sources: Rc<[Id]>,
}

#[derive(Clone, Debug)]
pub enum TeamRequest {
    Search(Search),
    Named { servers: Rc<[Id]>, keys: KeyRange },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hosting {
    Holds,
    Lacks,
}

#[derive(Clone)]
pub struct Candidate<P> {
    pub party: P,
    pub hosting: Hosting,
}

#[derive(Clone, Debug, Default)]
pub struct Sources {
    pub holding: Rc<[Id]>,
    pub complete: Rc<[Id]>,
}

#[derive(Clone, Debug)]
pub struct HotQuery {
    pub shards: Vec<KeyRange>,
    pub count: i32,
    pub most_reads: f64,
    pub least_reads: f64,
}

#[derive(Clone, Debug)]
pub struct HotShard {
    pub keys: KeyRange,
    pub metrics: Metrics,
}

#[derive(Clone, Debug)]
pub struct HotShards {
    pub shards: Vec<HotShard>,
    pub least_reads: f64,
    pub most_reads: f64,
}

impl Default for HotShards {
    fn default() -> Self {
        Self {
            shards: Vec::new(),
            least_reads: -1.0,
            most_reads: -1.0,
        }
    }
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct ServerCpu {
    pub server: Id,
    pub usage: f64,
}

pub struct Transfer<'a> {
    pub mover: Id,
    pub trace: Id,
    pub keys: &'a KeyRange,
    pub destinations: &'a [Id],
    pub healthy: &'a [Id],
}

pub struct Transferring {
    pub moved: Operation<()>,
    pub copied: Operation<()>,
}

pub struct Proposal<'a> {
    pub keys: &'a KeyRange,
    pub motive: Motive,
    pub cause: Cause,
    pub trace: Id,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Counterpart {
    Unavailable,
    Unpaired,
    Paired(Rc<[Id]>),
}

pub trait World: Host {
    type Party: Party;
    type Note: Note;

    fn tuning(&self) -> &Tuning;
    fn collections(&self) -> usize;
    fn is_suspicious(&self) -> bool;
    fn is_hurried(&self) -> bool;
    fn random_bits(&self) -> u64;
    fn random_id(&self) -> Id;
    fn note(&self, kind: &'static CStr, quiet: f64) -> Self::Note;
    fn publish(&self, condition: Condition, state: Switch);
    fn propose(&self, proposal: Proposal);
    fn watch_duration(&self, seconds: f64);

    fn sources(&self, keys: &KeyRange) -> Operation<Sources>;
    fn find_team(
        &self,
        collection: usize,
        request: &TeamRequest,
    ) -> Operation<Option<Candidate<Self::Party>>>;
    fn metrics(&self, keys: &KeyRange) -> Operation<Metrics>;
    fn average_shard_bytes(&self) -> Operation<i64>;
    fn hottest(&self, query: &HotQuery) -> Operation<HotShards>;
    fn processors(&self) -> Operation<Vec<ServerCpu>>;
    fn suspended_balancing(&self) -> Operation<Option<Bytes>>;

    fn move_keys(&self, transfer: Transfer) -> Transferring;
    fn clean_up(&self, mover: Id, keys: &KeyRange) -> Operation<()>;
    fn cleaning(&self) -> Operation<()>;

    fn shards_of(&self, team: &Team) -> Vec<KeyRange>;
    fn reassign(&self, keys: &KeyRange, teams: &[Team]);
    fn settle(&self, keys: &KeyRange);

    fn new_physical_shard(&self, debug: u64) -> u64;
    fn has_physical_shard(&self, shard: u64) -> bool;
    fn reusable_physical_shard(
        &self,
        team: &Team,
        metrics: &Metrics,
        excluded: &[u64],
        debug: u64,
    ) -> Option<u64>;
    fn counterpart(&self, shard: u64, metrics: &Metrics, debug: u64) -> Counterpart;
    fn place_in_physical_shard(
        &self,
        keys: &KeyRange,
        restored: Switch,
        teams: &[Team],
        shard: u64,
        metrics: &Metrics,
        debug: u64,
    );
}
