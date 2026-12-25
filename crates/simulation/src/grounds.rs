use crustacean_exported::exported;
use std::{cell::RefCell, ffi::c_void, future::pending, rc::Rc};

use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_shard_movement::{
    identity::Id,
    limits::{Bounds, Limits},
    metrics::Metrics,
    physical::{Ground, PhysicalShards, PhysicalTuning},
    survey::{Meter, Reading},
    team::Team,
    territory::{Change, Novelty, Residence},
    world::Counterpart,
};

use crate::{
    flow::{RawCompletion, RawOperation},
    host::FlowHost,
    memory::{Items, Span},
    relocations::RawCounterpart,
    shards::RawTeam,
    tracking::reading,
};

#[repr(C)]
pub struct RawGround {
    opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_random_bits() -> u64;
    fn crustacean_ground_close(ground: *mut RawGround);
    fn crustacean_ground_read(
        ground: *mut RawGround,
        keys: Span,
        bounds: *const Bounds,
        pieces: i32,
    ) -> *mut RawOperation;
}

struct Soil {
    raw: *mut RawGround,
    host: FlowHost,
    limits: Limits,
    tuning: PhysicalTuning,
}

impl Drop for Soil {
    fn drop(&mut self) {
        unsafe { crustacean_ground_close(self.raw) };
    }
}

#[derive(Clone)]
pub struct FlowGround(Rc<Soil>);

impl Hosted for FlowGround {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Meter for FlowGround {
    fn limits(&self) -> &Limits {
        &self.0.limits
    }

    fn read(&self, keys: &KeyRange, bounds: &Bounds, pieces: i32) -> Operation<Reading> {
        reading(unsafe { crustacean_ground_read(self.0.raw, Span::from(keys), bounds, pieces) })
    }
}

impl Ground for FlowGround {
    fn physical_tuning(&self) -> &PhysicalTuning {
        &self.0.tuning
    }

    fn random_bits(&self) -> u64 {
        unsafe { crustacean_random_bits() }
    }
}

pub type SharedPhysicalShards = RefCell<PhysicalShards<FlowGround>>;

unsafe fn teams_of(teams: &Items<RawTeam>) -> Vec<Team> {
    unsafe { teams.as_slice() }
        .iter()
        .map(|team| unsafe { team.to_team() })
        .collect()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_physical_open(
    ground: *mut RawGround,
    tuning: &PhysicalTuning,
    limits: &Limits,
    since: f64,
) -> *const SharedPhysicalShards {
    let ground = FlowGround(Rc::new(Soil {
        raw: ground,
        host: FlowHost { id: [0, 0] },
        limits: *limits,
        tuning: *tuning,
    }));
    Rc::into_raw(Rc::new(RefCell::new(PhysicalShards::new(ground, since))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_physical_guard(
    shards: *const SharedPhysicalShards,
    completion: RawCompletion,
) -> u64 {
    let shards = unsafe { Rc::from_raw(shards) };
    completion.run(async move {
        let outcome: Result<(), Fault> = pending().await;
        drop(shards);
        outcome
    })
}

#[exported]
pub extern "C-unwind" fn crustacean_physical_contains(
    shards: &SharedPhysicalShards,
    shard: u64,
) -> i32 {
    i32::from(shards.borrow().contains(shard))
}

#[exported]
pub extern "C-unwind" fn crustacean_physical_fresh_id(shards: &SharedPhysicalShards) -> u64 {
    shards.borrow().fresh_id()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_physical_reusable(
    shards: &SharedPhysicalShards,
    team: RawTeam,
    metrics: &Metrics,
    excluded: Items<u64>,
) -> u64 {
    let (team, excluded) = unsafe { (team.to_team(), excluded.as_slice()) };
    let reusable = shards.borrow().reusable(&team, metrics, excluded);
    reusable.unwrap_or_default()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_physical_counterpart(
    shards: &SharedPhysicalShards,
    shard: u64,
    metrics: &Metrics,
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, Items<Id>),
) -> RawCounterpart {
    let counterpart = shards.borrow().counterpart(shard, metrics);
    if let Counterpart::Paired(servers) = &counterpart {
        visit(context, Items::from(&**servers));
    }
    RawCounterpart::from(&counterpart)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_physical_restore(
    shards: &SharedPhysicalShards,
    keys: Span,
    teams: Items<RawTeam>,
    shard: u64,
) {
    let (keys, teams) = unsafe { (keys.to_range(), teams_of(&teams)) };
    shards.borrow_mut().restore(&keys, &teams, shard);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_physical_move_in(
    shards: &SharedPhysicalShards,
    keys: Span,
    teams: Items<RawTeam>,
    shard: u64,
    metrics: &Metrics,
) {
    let (keys, teams) = unsafe { (keys.to_range(), teams_of(&teams)) };
    shards.borrow_mut().move_in(&keys, &teams, shard, *metrics);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_physical_register(
    shards: &SharedPhysicalShards,
    keys: Span,
    new: &Metrics,
    old: &Metrics,
    novelty: Novelty,
) -> i32 {
    let keys = unsafe { keys.to_range() };
    let residence = shards.borrow_mut().register(&Change {
        keys: &keys,
        new: *new,
        old: *old,
        novelty,
    });
    match residence {
        Residence::Stays => 0,
        Residence::MustLeave => 1,
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_physical_clean_up(shards: &SharedPhysicalShards) {
    shards.borrow_mut().clean_up();
}

#[exported]
pub extern "C-unwind" fn crustacean_physical_log(shards: &SharedPhysicalShards) {
    shards.borrow().log();
}
