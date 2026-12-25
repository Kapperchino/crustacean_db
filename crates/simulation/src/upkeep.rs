use crustacean_exported::exported;
use crustacean_shard_teams::{
    roster::{Pause, ServerId},
    upkeep::{Balance, BuildPlan, Caution, Loads, Room, Strain, Tolerance, Upkeep},
};

use crate::{
    memory::Items,
    roster::{Owner, RawGoals, position, roster},
};

#[exported]
pub unsafe extern "C-unwind" fn crustacean_upkeep_plan(
    owner: Owner,
    goals: RawGoals,
    relief: i64,
    wiggling: i32,
) -> BuildPlan {
    let goals = unsafe { goals.goals() };
    let roster = roster(owner);
    Upkeep(&roster.borrow()).plan(&goals, relief, wiggling)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_upkeep_first_exposed(
    owner: Owner,
    excluded: Items<ServerId>,
    replicas: usize,
) -> i64 {
    let roster = roster(owner);
    let excluded = unsafe { excluded.as_slice() };
    let exposed = Upkeep(&roster.borrow()).first_exposed(excluded, replicas);
    position(exposed)
}

#[repr(i32)]
pub enum Found {
    Unmeasured,
    Lacking,
    Idle,
    Loaded,
}

#[repr(C)]
pub struct RawBalance {
    found: Found,
    server: ServerId,
    loads: Loads,
}

#[repr(C)]
pub struct RawRoom {
    found: Found,
    server: ServerId,
}

const NOBODY: ServerId = ServerId { high: 0, low: 0 };

const NOTHING: Loads = Loads {
    total: 0.0,
    average: 0.0,
    least: 0.0,
    servers: 0,
    light: 0,
};

#[exported]
pub extern "C-unwind" fn crustacean_upkeep_balance(
    owner: Owner,
    small: i64,
    lightest: f64,
) -> RawBalance {
    let roster = roster(owner);
    let balance = Upkeep(&roster.borrow()).balance(small, lightest);
    match balance {
        Balance::Unmeasured(server) => RawBalance {
            found: Found::Unmeasured,
            server,
            loads: NOTHING,
        },
        Balance::Idle(loads) => RawBalance {
            found: Found::Idle,
            server: NOBODY,
            loads,
        },
        Balance::Loaded(loads) => RawBalance {
            found: Found::Loaded,
            server: NOBODY,
            loads,
        },
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_upkeep_room(owner: Owner, ratio: f64) -> RawRoom {
    let roster = roster(owner);
    let room = Upkeep(&roster.borrow()).room(ratio);
    match room {
        Room::Unmeasured(server) => RawRoom {
            found: Found::Unmeasured,
            server,
        },
        Room::Lacking(server) => RawRoom {
            found: Found::Lacking,
            server,
        },
        Room::Everywhere => RawRoom {
            found: Found::Idle,
            server: NOBODY,
        },
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_caution_judge(
    caution: &mut Caution,
    strain: Strain,
    tolerance: Tolerance,
    current: Pause,
) -> Pause {
    caution.judge(strain, tolerance, current)
}
