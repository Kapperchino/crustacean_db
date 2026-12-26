use std::ffi::c_void;

use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_shard_teams::{
    roster::ServerId,
    steering::{
        Exposure, Freight, Helm, Inspector, Placement, Rampart, Rank, Residence, Settlement, Watch,
        dismiss_abandoned, inspect_localities, mend_replication, settle, steer,
    },
    tracker::Answer,
};

use crate::{
    file_backup::explained,
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items, collected, written},
};

type Context = *mut c_void;

#[repr(C)]
pub struct RawInspector {
    context: Context,
    distributor: [u64; 2],
    delay: f64,
    release: extern "C-unwind" fn(Context),
    survey: extern "C-unwind" fn(Context) -> *mut RawOperation,
    workers: extern "C-unwind" fn(Context) -> usize,
    address: extern "C-unwind" fn(Context, usize, Collector<Items<u8>>),
    placement: extern "C-unwind" fn(Context, usize) -> Placement,
    pardon: extern "C-unwind" fn(Context, usize),
    suspects: extern "C-unwind" fn(Context) -> usize,
    suspect: extern "C-unwind" fn(Context, usize, Collector<Items<u8>>),
    forget: extern "C-unwind" fn(Context, usize),
    recruit_again: extern "C-unwind" fn(Context),
}

impl Drop for RawInspector {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowInspector {
    host: FlowHost,
    raw: RawInspector,
}

impl From<RawInspector> for FlowInspector {
    fn from(raw: RawInspector) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Inspector for FlowInspector {
    type Host = FlowHost;

    fn delay(&self) -> f64 {
        self.raw.delay
    }

    fn address(&self, worker: usize) -> String {
        written(|text| (self.raw.address)(self.raw.context, worker, text))
    }

    fn suspect(&self, place: usize) -> String {
        written(|text| (self.raw.suspect)(self.raw.context, place, text))
    }

    fn explain(&self, fault: Fault) -> String {
        explained(fault)
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn survey(&self) -> Operation<()> {
        finished((self.raw.survey)(self.raw.context))
    }

    fn workers(&self) -> usize {
        (self.raw.workers)(self.raw.context)
    }

    fn placement(&self, worker: usize) -> Placement {
        (self.raw.placement)(self.raw.context, worker)
    }

    fn pardon(&self, worker: usize) {
        (self.raw.pardon)(self.raw.context, worker);
    }

    fn suspects(&self) -> usize {
        (self.raw.suspects)(self.raw.context)
    }

    fn forget(&self, place: usize) {
        (self.raw.forget)(self.raw.context, place);
    }

    fn recruit_again(&self) {
        (self.raw.recruit_again)(self.raw.context);
    }
}

#[repr(C)]
pub struct RawRampart {
    context: Context,
    distributor: [u64; 2],
    delay: f64,
    most_checked: i32,
    release: extern "C-unwind" fn(Context),
    large_teams: extern "C-unwind" fn(Context) -> usize,
    is_abandoned: extern "C-unwind" fn(Context, usize) -> Answer,
    dismiss: extern "C-unwind" fn(Context, usize),
    largest_team: extern "C-unwind" fn(Context) -> i32,
    expose: extern "C-unwind" fn(Context, usize) -> usize,
    exposure: extern "C-unwind" fn(Context, usize) -> Exposure,
    relocate: extern "C-unwind" fn(Context, usize),
    cover: extern "C-unwind" fn(Context, usize),
}

impl Drop for RawRampart {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowRampart {
    host: FlowHost,
    raw: RawRampart,
}

impl From<RawRampart> for FlowRampart {
    fn from(raw: RawRampart) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Rampart for FlowRampart {
    type Host = FlowHost;

    fn delay(&self) -> f64 {
        self.raw.delay
    }

    fn most_checked(&self) -> i32 {
        self.raw.most_checked
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn large_teams(&self) -> usize {
        (self.raw.large_teams)(self.raw.context)
    }

    fn is_abandoned(&self, team: usize) -> Answer {
        (self.raw.is_abandoned)(self.raw.context, team)
    }

    fn dismiss(&self, team: usize) {
        (self.raw.dismiss)(self.raw.context, team);
    }

    fn largest_team(&self) -> i32 {
        (self.raw.largest_team)(self.raw.context)
    }

    fn expose(&self, limit: usize) -> usize {
        (self.raw.expose)(self.raw.context, limit)
    }

    fn exposure(&self, shard: usize) -> Exposure {
        (self.raw.exposure)(self.raw.context, shard)
    }

    fn relocate(&self, shard: usize) {
        (self.raw.relocate)(self.raw.context, shard);
    }

    fn cover(&self, shard: usize) {
        (self.raw.cover)(self.raw.context, shard);
    }
}

#[repr(C)]
pub struct RawSettlement {
    context: Context,
    distributor: [u64; 2],
    release: extern "C-unwind" fn(Context),
    servers: extern "C-unwind" fn(Context) -> usize,
    residence: extern "C-unwind" fn(Context, usize) -> Residence,
    server: extern "C-unwind" fn(Context, usize) -> ServerId,
    locality: extern "C-unwind" fn(Context, usize, Collector<Items<u8>>),
    suspect: extern "C-unwind" fn(Context, usize),
    is_inspected: extern "C-unwind" fn(Context) -> Answer,
    inspect: extern "C-unwind" fn(Context),
    admit: extern "C-unwind" fn(Context, usize),
    teams: extern "C-unwind" fn(Context) -> usize,
    add_team: extern "C-unwind" fn(Context, usize),
}

impl Drop for RawSettlement {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowSettlement {
    host: FlowHost,
    raw: RawSettlement,
}

impl From<RawSettlement> for FlowSettlement {
    fn from(raw: RawSettlement) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Settlement for FlowSettlement {
    type Host = FlowHost;

    fn locality(&self, place: usize) -> String {
        written(|text| (self.raw.locality)(self.raw.context, place, text))
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn servers(&self) -> usize {
        (self.raw.servers)(self.raw.context)
    }

    fn residence(&self, place: usize) -> Residence {
        (self.raw.residence)(self.raw.context, place)
    }

    fn server(&self, place: usize) -> ServerId {
        (self.raw.server)(self.raw.context, place)
    }

    fn suspect(&self, place: usize) {
        (self.raw.suspect)(self.raw.context, place);
    }

    fn is_inspected(&self) -> Answer {
        (self.raw.is_inspected)(self.raw.context)
    }

    fn inspect(&self) {
        (self.raw.inspect)(self.raw.context);
    }

    fn admit(&self, place: usize) {
        (self.raw.admit)(self.raw.context, place);
    }

    fn teams(&self) -> usize {
        (self.raw.teams)(self.raw.context)
    }

    fn add_team(&self, place: usize) {
        (self.raw.add_team)(self.raw.context, place);
    }
}

#[repr(C)]
pub struct RawHelm {
    context: Context,
    distributor: [u64; 2],
    primary: Answer,
    log_interval: f64,
    release: extern "C-unwind" fn(Context),
    settled: extern "C-unwind" fn(Context) -> *mut RawOperation,
    forget_origin: extern "C-unwind" fn(Context),
    failure: extern "C-unwind" fn(Context) -> *mut RawOperation,
    tracking_failure: extern "C-unwind" fn(Context) -> *mut RawOperation,
    ready: extern "C-unwind" fn(Context) -> *mut RawOperation,
    is_due: extern "C-unwind" fn(Context, Watch) -> Answer,
    begin: extern "C-unwind" fn(Context, Watch),
    report_teams: extern "C-unwind" fn(Context),
    removed_server: extern "C-unwind" fn(Context) -> *mut RawOperation,
    remove_server: extern "C-unwind" fn(Context),
    removed_twin: extern "C-unwind" fn(Context) -> *mut RawOperation,
    remove_twin: extern "C-unwind" fn(Context),
    announce_removal: extern "C-unwind" fn(Context),
    recruit_again: extern "C-unwind" fn(Context),
    health_changed: extern "C-unwind" fn(Context) -> *mut RawOperation,
    lacks_healthy_teams: extern "C-unwind" fn(Context) -> Answer,
    freight: extern "C-unwind" fn(Context) -> Freight,
    ranks: extern "C-unwind" fn(Context, Collector<Rank>),
}

impl Drop for RawHelm {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowHelm {
    host: FlowHost,
    raw: RawHelm,
}

impl From<RawHelm> for FlowHelm {
    fn from(raw: RawHelm) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Helm for FlowHelm {
    type Host = FlowHost;

    fn primary(&self) -> Answer {
        self.raw.primary
    }

    fn log_interval(&self) -> f64 {
        self.raw.log_interval
    }

    fn ranks(&self) -> Vec<Rank> {
        collected(|ranks| (self.raw.ranks)(self.raw.context, ranks))
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn settled(&self) -> Operation<()> {
        finished((self.raw.settled)(self.raw.context))
    }

    fn forget_origin(&self) {
        (self.raw.forget_origin)(self.raw.context);
    }

    fn failure(&self) -> Operation<()> {
        finished((self.raw.failure)(self.raw.context))
    }

    fn tracking_failure(&self) -> Operation<()> {
        finished((self.raw.tracking_failure)(self.raw.context))
    }

    fn ready(&self) -> Operation<()> {
        finished((self.raw.ready)(self.raw.context))
    }

    fn is_due(&self, watch: Watch) -> Answer {
        (self.raw.is_due)(self.raw.context, watch)
    }

    fn begin(&self, watch: Watch) {
        (self.raw.begin)(self.raw.context, watch);
    }

    fn report_teams(&self) {
        (self.raw.report_teams)(self.raw.context);
    }

    fn removed_server(&self) -> Operation<()> {
        finished((self.raw.removed_server)(self.raw.context))
    }

    fn remove_server(&self) {
        (self.raw.remove_server)(self.raw.context);
    }

    fn removed_twin(&self) -> Operation<()> {
        finished((self.raw.removed_twin)(self.raw.context))
    }

    fn remove_twin(&self) {
        (self.raw.remove_twin)(self.raw.context);
    }

    fn announce_removal(&self) {
        (self.raw.announce_removal)(self.raw.context);
    }

    fn recruit_again(&self) {
        (self.raw.recruit_again)(self.raw.context);
    }

    fn health_changed(&self) -> Operation<()> {
        finished((self.raw.health_changed)(self.raw.context))
    }

    fn lacks_healthy_teams(&self) -> Answer {
        (self.raw.lacks_healthy_teams)(self.raw.context)
    }

    fn freight(&self) -> Freight {
        (self.raw.freight)(self.raw.context)
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_steering_inspect_localities(
    raw: RawInspector,
    completion: RawCompletion,
) -> u64 {
    completion.run(inspect_localities(FlowInspector::from(raw)))
}

#[exported]
pub extern "C-unwind" fn crustacean_steering_mend_replication(
    raw: RawRampart,
    completion: RawCompletion,
) -> u64 {
    completion.run(mend_replication(FlowRampart::from(raw)))
}

#[exported]
pub extern "C-unwind" fn crustacean_steering_settle(
    raw: RawSettlement,
    completion: RawCompletion,
) -> u64 {
    completion.run(settle(FlowSettlement::from(raw)))
}

#[exported]
pub extern "C-unwind" fn crustacean_steering_steer(raw: RawHelm, completion: RawCompletion) -> u64 {
    completion.run(steer(FlowHelm::from(raw)))
}

#[exported]
pub extern "C-unwind" fn crustacean_steering_dismiss_abandoned(raw: RawRampart) {
    dismiss_abandoned(&FlowRampart::from(raw));
}
