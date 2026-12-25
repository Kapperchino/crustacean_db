use crustacean_exported::exported;
use crustacean_shard_teams::{
    fitness::{Ban, Case, Fitness, Recovery, Rivalry, Verdict},
    tracker::Answer,
};

use crate::memory::Items;

#[exported]
pub unsafe extern "C-unwind" fn crustacean_fitness_worst_ban(bans: Items<Ban>) -> Verdict {
    Verdict::worst_of(unsafe { bans.as_slice() })
}

#[exported]
pub extern "C-unwind" fn crustacean_fitness_rivalry(
    healthy: Answer,
    its_shards: usize,
    own_shards: usize,
) -> Rivalry {
    Rivalry::between(healthy, its_shards, own_shards)
}

#[exported]
pub extern "C-unwind" fn crustacean_fitness_judge(case: Case) -> Fitness {
    case.judge()
}

#[exported]
pub extern "C-unwind" fn crustacean_fitness_needs_teams(recovery: Recovery) -> Answer {
    recovery.needs_teams()
}
