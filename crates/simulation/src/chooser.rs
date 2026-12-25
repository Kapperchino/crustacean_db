use crustacean_exported::exported;
use std::ffi::c_void;

use crustacean_shard_teams::{
    chooser::{
        Breadth, Chooser, Ledger, Occupancy, Pivots, Preference, Queues, Ranking, Request, Rules,
        ShardLimit, Sources, Stuck, Verdict, ZeroHealthy,
    },
    roster::ServerId,
};

use crate::{
    host::FlowHost,
    memory::Items,
    roster::{Owner, roster, side},
};

#[repr(C)]
pub struct RawRequest {
    prefers_sources: i32,
    considers_every_team: i32,
    prefers_low_disk: i32,
    prefers_low_reads: i32,
    ranks_by_reads: i32,
    needs_shards: i32,
    prefers_few_shards: i32,
    avoids_queues: i32,
    zero_healthy: i32,
    inflight_penalty: f64,
    complete_sources: Items<ServerId>,
    paused: Items<ServerId>,
}

fn either<T>(flag: i32, unset: T, set: T) -> T {
    match flag {
        0 => unset,
        _ => set,
    }
}

impl RawRequest {
    unsafe fn request(&self) -> Request {
        Request {
            sources: either(self.prefers_sources, Sources::Ignored, Sources::Preferred),
            breadth: either(
                self.considers_every_team,
                Breadth::Sample,
                Breadth::Everything,
            ),
            disk: either(self.prefers_low_disk, Preference::Higher, Preference::Lower),
            read: either(
                self.prefers_low_reads,
                Preference::Higher,
                Preference::Lower,
            ),
            ranking: either(self.ranks_by_reads, Ranking::ByLoad, Ranking::ByReadLoad),
            occupancy: either(self.needs_shards, Occupancy::Any, Occupancy::WithShards),
            shard_limit: either(
                self.prefers_few_shards,
                ShardLimit::Ignored,
                ShardLimit::Preferred,
            ),
            queues: either(self.avoids_queues, Queues::Ignored, Queues::Avoided),
            zero_healthy: either(self.zero_healthy, ZeroHealthy::No, ZeroHealthy::Yes),
            inflight_penalty: self.inflight_penalty,
            complete_sources: unsafe { self.complete_sources.as_slice() }.to_vec(),
            paused: unsafe { self.paused.as_slice() }.first().copied(),
        }
    }
}

#[repr(C)]
pub struct RawChoice {
    team: u64,
    settled: i32,
    stuck: i32,
    unmeasured: usize,
    overlong: usize,
}

#[repr(C)]
pub struct RawLedger {
    collection: *mut c_void,
    distributor: [u64; 2],
    primary: i32,
    has_shards: extern "C-unwind" fn(*mut c_void, Items<ServerId>) -> i32,
    shards: extern "C-unwind" fn(*mut c_void, Items<ServerId>) -> usize,
    short_of_space: extern "C-unwind" fn(*mut c_void, f64),
}

impl Ledger for RawLedger {
    fn has_shards(&self, servers: &[ServerId]) -> bool {
        (self.has_shards)(self.collection, Items::from(servers)) != 0
    }

    fn shards(&self, servers: &[ServerId]) -> usize {
        (self.shards)(self.collection, Items::from(servers))
    }

    fn short_of_space(&self, pivot: f64) {
        (self.short_of_space)(self.collection, pivot);
    }
}

impl RawLedger {
    fn consult<T>(
        &self,
        owner: Owner,
        rules: Rules,
        id: [u64; 2],
        work: impl FnOnce(&Chooser<'_, FlowHost, Self>) -> T,
    ) -> T {
        work(&Chooser {
            roster: &roster(owner),
            rules,
            side: side(self.primary),
            host: &FlowHost { id },
            ledger: self,
        })
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_chooser_update_pivots(
    owner: Owner,
    rules: Rules,
    ledger: RawLedger,
    previous: Pivots,
) -> Pivots {
    ledger.consult(owner, rules, ledger.distributor, |chooser| {
        chooser.update_pivots(previous)
    })
}

#[exported]
pub extern "C-unwind" fn crustacean_chooser_queue_threshold(
    owner: Owner,
    rules: Rules,
    ledger: RawLedger,
) -> i64 {
    ledger.consult(owner, rules, [0, 0], |chooser| chooser.queue_threshold())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_chooser_choose(
    owner: Owner,
    rules: Rules,
    ledger: RawLedger,
    request: RawRequest,
) -> RawChoice {
    let request = unsafe { request.request() };
    let choice = ledger.consult(owner, rules, [0, 0], |chooser| chooser.choose(&request));
    let stuck = match choice.stuck {
        Stuck::Unchanged => 0,
        Stuck::Cleared => 1,
        Stuck::Longer => 2,
    };
    let (team, settled) = match choice.verdict {
        Verdict::Settled(team) => (team.into(), 1),
        Verdict::Best(team) => (team.into(), 0),
        Verdict::Nothing => (0, 0),
    };
    RawChoice {
        team,
        settled,
        stuck,
        unmeasured: choice.skipped.unmeasured,
        overlong: choice.skipped.overlong,
    }
}
