use crustacean_exported::exported;
use std::ffi::c_void;

use crustacean_shard_teams::{
    gathering::{Gatherer, Gathering, LargeTeam, Limits, Placement},
    roster::ServerId,
};

use crate::{
    host::FlowHost,
    memory::Items,
    roster::{Owner, RawGoals, roster, standing},
};

#[repr(C)]
pub struct RawLargeTeam {
    servers: Items<ServerId>,
    shards: usize,
    unhealthy: i32,
}

#[repr(i32)]
pub enum Outcome {
    Crowded,
    TooFew,
    Gathered,
}

#[repr(C)]
pub struct RawGathering {
    outcome: Outcome,
    satisfied: i32,
    count: usize,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_gather(
    owner: Owner,
    goals: RawGoals,
    limits: Limits,
    teams: Items<RawLargeTeam>,
    members: *mut c_void,
    add: extern "C-unwind" fn(*mut c_void, ServerId),
) -> RawGathering {
    let goals = unsafe { goals.goals() };
    let teams = unsafe { teams.as_slice() }.iter().map(|team| LargeTeam {
        servers: unsafe { team.servers.as_slice() }.to_vec(),
        standing: standing(team.unhealthy),
        shards: team.shards,
    });
    let teams: Vec<_> = teams.collect();
    let roster = roster(owner);
    let gathering = Gatherer {
        roster: &mut roster.borrow_mut(),
        goals: &goals,
        host: &FlowHost { id: [0, 0] },
    }
    .gather(limits, &teams);
    match gathering {
        Gathering::Crowded(count) => RawGathering {
            outcome: Outcome::Crowded,
            satisfied: 0,
            count,
        },
        Gathering::TooFew { servers, placement } => RawGathering {
            outcome: Outcome::TooFew,
            satisfied: i32::from(placement == Placement::Satisfied),
            count: servers,
        },
        Gathering::Gathered(servers) => {
            let count = servers.len();
            servers.into_iter().for_each(|id| add(members, id));
            RawGathering {
                outcome: Outcome::Gathered,
                satisfied: 1,
                count,
            }
        }
    }
}
