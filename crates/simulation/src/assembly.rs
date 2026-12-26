use std::ffi::c_void;

use crustacean_exported::exported;
use crustacean_runtime::host::Operation;
use crustacean_shard_teams::{
    assembly::{
        Achievement, Foreman, Herald, Holdings, Quotas, Tally, Workshop, announce_tracking,
        assemble, check_teams, report_teams,
    },
    roster::ServerId,
    tracker::Answer,
    upkeep::BuildPlan,
};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items, collected, written},
};

type Context = *mut c_void;

#[repr(C)]
pub struct RawWorkshop {
    context: Context,
    distributor: [u64; 2],
    primary: Answer,
    release: extern "C-unwind" fn(Context),
    quotas: extern "C-unwind" fn(Context) -> Quotas,
    topic: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    holdings: extern "C-unwind" fn(Context) -> Holdings,
    tally: extern "C-unwind" fn(Context) -> Tally,
    is_rescued: extern "C-unwind" fn(Context) -> Answer,
    gather: extern "C-unwind" fn(Context) -> usize,
    able_members: extern "C-unwind" fn(Context, usize, Collector<ServerId>),
    teams_of: extern "C-unwind" fn(Context, ServerId) -> usize,
    members: extern "C-unwind" fn(Context, ServerId, usize, Collector<ServerId>),
    satisfies: extern "C-unwind" fn(Context, Items<ServerId>) -> Answer,
    select: extern "C-unwind" fn(Context, Items<ServerId>, Collector<ServerId>),
    adopt: extern "C-unwind" fn(Context, Items<ServerId>),
    end_rescue: extern "C-unwind" fn(Context),
    restarted: extern "C-unwind" fn(Context) -> *mut RawOperation,
    awaits_recruit: extern "C-unwind" fn(Context) -> Answer,
    absence_changed: extern "C-unwind" fn(Context) -> *mut RawOperation,
    plan: extern "C-unwind" fn(Context) -> BuildPlan,
    mark: extern "C-unwind" fn(Context, Achievement),
    lacks_teams: extern "C-unwind" fn(Context) -> Answer,
    build: extern "C-unwind" fn(Context, i64, i64, i64) -> i32,
    judge_quality: extern "C-unwind" fn(Context),
}

impl Drop for RawWorkshop {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowWorkshop {
    host: FlowHost,
    raw: RawWorkshop,
}

impl From<RawWorkshop> for FlowWorkshop {
    fn from(raw: RawWorkshop) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Workshop for FlowWorkshop {
    type Host = FlowHost;

    fn primary(&self) -> Answer {
        self.raw.primary
    }

    fn able_members(&self, team: usize) -> Vec<ServerId> {
        collected(|members| (self.raw.able_members)(self.raw.context, team, members))
    }

    fn members(&self, server: ServerId, team: usize) -> Vec<ServerId> {
        collected(|members| (self.raw.members)(self.raw.context, server, team, members))
    }

    fn satisfies(&self, servers: &[ServerId]) -> Answer {
        (self.raw.satisfies)(self.raw.context, servers.into())
    }

    fn select(&self, servers: &[ServerId]) -> Vec<ServerId> {
        collected(|chosen| (self.raw.select)(self.raw.context, servers.into(), chosen))
    }

    fn adopt(&self, servers: &[ServerId]) {
        (self.raw.adopt)(self.raw.context, servers.into());
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn quotas(&self) -> Quotas {
        (self.raw.quotas)(self.raw.context)
    }

    fn topic(&self) -> String {
        written(|text| (self.raw.topic)(self.raw.context, text))
    }

    fn holdings(&self) -> Holdings {
        (self.raw.holdings)(self.raw.context)
    }

    fn tally(&self) -> Tally {
        (self.raw.tally)(self.raw.context)
    }

    fn is_rescued(&self) -> Answer {
        (self.raw.is_rescued)(self.raw.context)
    }

    fn gather(&self) -> usize {
        (self.raw.gather)(self.raw.context)
    }

    fn teams_of(&self, server: ServerId) -> usize {
        (self.raw.teams_of)(self.raw.context, server)
    }

    fn end_rescue(&self) {
        (self.raw.end_rescue)(self.raw.context);
    }

    fn restarted(&self) -> Operation<()> {
        finished((self.raw.restarted)(self.raw.context))
    }

    fn awaits_recruit(&self) -> Answer {
        (self.raw.awaits_recruit)(self.raw.context)
    }

    fn absence_changed(&self) -> Operation<()> {
        finished((self.raw.absence_changed)(self.raw.context))
    }

    fn plan(&self) -> BuildPlan {
        (self.raw.plan)(self.raw.context)
    }

    fn mark(&self, achievement: Achievement) {
        (self.raw.mark)(self.raw.context, achievement);
    }

    fn lacks_teams(&self) -> Answer {
        (self.raw.lacks_teams)(self.raw.context)
    }

    fn build(&self, wanted: i64, desired: i64, most: i64) -> i32 {
        (self.raw.build)(self.raw.context, wanted, desired, most)
    }

    fn judge_quality(&self) {
        (self.raw.judge_quality)(self.raw.context);
    }
}

#[repr(C)]
pub struct RawForeman {
    context: Context,
    release: extern "C-unwind" fn(Context),
    rested: extern "C-unwind" fn(Context) -> *mut RawOperation,
    is_building: extern "C-unwind" fn(Context) -> Answer,
    built: extern "C-unwind" fn(Context) -> *mut RawOperation,
    takes_order: extern "C-unwind" fn(Context) -> Answer,
    start: extern "C-unwind" fn(Context),
}

impl Drop for RawForeman {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowForeman {
    raw: RawForeman,
}

impl From<RawForeman> for FlowForeman {
    fn from(raw: RawForeman) -> Self {
        Self { raw }
    }
}

impl Foreman for FlowForeman {
    fn rested(&self) -> Operation<()> {
        finished((self.raw.rested)(self.raw.context))
    }

    fn is_building(&self) -> Answer {
        (self.raw.is_building)(self.raw.context)
    }

    fn built(&self) -> Operation<()> {
        finished((self.raw.built)(self.raw.context))
    }

    fn takes_order(&self) -> Answer {
        (self.raw.takes_order)(self.raw.context)
    }

    fn start(&self) {
        (self.raw.start)(self.raw.context);
    }
}

#[repr(C)]
pub struct RawHerald {
    context: Context,
    delay: f64,
    release: extern "C-unwind" fn(Context),
    signalled: extern "C-unwind" fn(Context) -> *mut RawOperation,
    announces: extern "C-unwind" fn(Context) -> Answer,
    distributor: extern "C-unwind" fn(Context) -> ServerId,
    topic: extern "C-unwind" fn(Context, Collector<Items<u8>>),
}

impl Drop for RawHerald {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowHerald {
    host: FlowHost,
    raw: RawHerald,
}

impl From<RawHerald> for FlowHerald {
    fn from(raw: RawHerald) -> Self {
        Self {
            host: FlowHost { id: [0; 2] },
            raw,
        }
    }
}

impl Herald for FlowHerald {
    type Host = FlowHost;

    fn delay(&self) -> f64 {
        self.raw.delay
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn signalled(&self) -> Operation<()> {
        finished((self.raw.signalled)(self.raw.context))
    }

    fn announces(&self) -> Answer {
        (self.raw.announces)(self.raw.context)
    }

    fn distributor(&self) -> ServerId {
        (self.raw.distributor)(self.raw.context)
    }

    fn topic(&self) -> String {
        written(|text| (self.raw.topic)(self.raw.context, text))
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_assembly_assemble(
    raw: RawWorkshop,
    completion: RawCompletion,
) -> u64 {
    completion.run(assemble(FlowWorkshop::from(raw)))
}

#[exported]
pub extern "C-unwind" fn crustacean_assembly_check_teams(
    raw: RawForeman,
    completion: RawCompletion,
) -> u64 {
    completion.run(check_teams(FlowForeman::from(raw)))
}

#[exported]
pub extern "C-unwind" fn crustacean_assembly_announce_tracking(
    raw: RawHerald,
    completion: RawCompletion,
) -> u64 {
    completion.run(announce_tracking(FlowHerald::from(raw)))
}

#[exported]
pub extern "C-unwind" fn crustacean_assembly_report_teams(raw: RawWorkshop) {
    report_teams(&FlowWorkshop::from(raw));
}
