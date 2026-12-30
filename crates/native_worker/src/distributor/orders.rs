use crustacean_core::key::KeyRange;
use crustacean_knobs::{book::Knobs, table};
use crustacean_runtime::fault::Fault;
use crustacean_shard_movement::{
    identity::Id,
    relocation::{Order, Task},
    territory::Wish,
    urgency::{Cause, Motive, Priorities, Urgency},
};
use crustacean_wire::uid::Uid;

use super::store::id;

const NEVER: i32 = -1;

pub type Urgencies = [Urgency; Motive::ALL.len()];

pub struct Ranking {
    pub urgencies: Urgencies,
    table: Priorities,
}

fn urgency(knobs: &Knobs, motive: Motive) -> Urgency {
    let knob = match motive {
        Motive::Invalid => None,
        Motive::RecoverMove => Some(&table::PRIORITY_RECOVER_MOVE),
        Motive::RebalanceUnderutilizedTeam => Some(&table::PRIORITY_REBALANCE_UNDERUTILIZED_TEAM),
        Motive::RebalanceOverutilizedTeam => Some(&table::PRIORITY_REBALANCE_OVERUTILIZED_TEAM),
        Motive::RebalanceReadOverutilizedTeam => {
            Some(&table::PRIORITY_REBALANCE_READ_OVERUTIL_TEAM)
        }
        Motive::RebalanceReadUnderutilizedTeam => {
            Some(&table::PRIORITY_REBALANCE_READ_UNDERUTIL_TEAM)
        }
        Motive::PerpetualWiggle => Some(&table::PRIORITY_PERPETUAL_STORAGE_WIGGLE),
        Motive::TeamHealthy => Some(&table::PRIORITY_TEAM_HEALTHY),
        Motive::TeamContainsUndesiredServer => {
            Some(&table::PRIORITY_TEAM_CONTAINS_UNDESIRED_SERVER)
        }
        Motive::TeamRedundant => Some(&table::PRIORITY_TEAM_REDUNDANT),
        Motive::MergeShard => Some(&table::PRIORITY_MERGE_SHARD),
        Motive::PopulateRegion => Some(&table::PRIORITY_POPULATE_REGION),
        Motive::TeamUnhealthy => Some(&table::PRIORITY_TEAM_UNHEALTHY),
        Motive::TeamTwoLeft => Some(&table::PRIORITY_TEAM_2_LEFT),
        Motive::TeamOneLeft => Some(&table::PRIORITY_TEAM_1_LEFT),
        Motive::TeamFailed => Some(&table::PRIORITY_TEAM_FAILED),
        Motive::TeamNoneLeft => Some(&table::PRIORITY_TEAM_0_LEFT),
        Motive::SplitShard => Some(&table::PRIORITY_SPLIT_SHARD),
        Motive::EnforceMoveOutOfPhysicalShard => {
            Some(&table::PRIORITY_ENFORCE_MOVE_OUT_OF_PHYSICAL_SHARD)
        }
        Motive::RebalanceStorageQueue => Some(&table::PRIORITY_REBALANCE_STORAGE_QUEUE),
    };
    Urgency(knob.map_or(NEVER, |knob| knobs.get(knob) as i32))
}

impl TryFrom<&Knobs> for Ranking {
    type Error = Fault;

    fn try_from(knobs: &Knobs) -> Result<Self, Fault> {
        let urgencies = Motive::ALL.map(|motive| urgency(knobs, motive));
        let table = Priorities::new(urgencies);
        let table = table.ok_or_else(|| Fault::violated("no two motives are equally urgent"))?;
        Ok(Self { urgencies, table })
    }
}

impl Ranking {
    pub fn urgency(&self, motive: Motive) -> Urgency {
        self.table.urgency(motive)
    }

    pub fn repair(&self, keys: KeyRange, priority: i32) -> Order {
        let urgency = Urgency(priority);
        Order {
            keys,
            urgency,
            task: Task::Relocate,
            mover: Id::ANONYMOUS_MOVE,
            cause: Cause::Other,
            motive: self.table.motive(urgency).unwrap_or(Motive::Invalid),
            trace: id(Uid::random()),
        }
    }

    pub fn granted(&self, wish: &Wish) -> Order {
        Order {
            keys: wish.keys.clone(),
            urgency: self.urgency(wish.motive),
            task: Task::Relocate,
            mover: Id::ANONYMOUS_MOVE,
            cause: wish.cause,
            motive: wish.motive,
            trace: Id::NONE,
        }
    }
}
