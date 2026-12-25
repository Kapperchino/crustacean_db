use crustacean_exported::exported;
use crustacean_shard_teams::{
    roster::ServerId,
    tracker::{
        Answer, Counting, Duty, Holder, Priorities, Scene, Sighting, Tally, Tracker, Trouble,
    },
};

use crate::{
    memory::Items,
    roster::{Owner, roster},
};

#[exported]
pub unsafe extern "C-unwind" fn crustacean_roster_holder(
    owner: Owner,
    servers: Items<ServerId>,
) -> Holder {
    let servers = unsafe { servers.as_slice() };
    roster(owner).borrow().holder(servers)
}

#[exported]
pub extern "C-unwind" fn crustacean_tracker_new(
    duty: Duty,
    counting: Counting,
    size: usize,
    misconfigured: Answer,
    none_healthy: Answer,
) -> Tracker {
    Tracker::new(duty, counting, size, misconfigured, none_healthy)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tracker_observe(
    tracker: &mut Tracker,
    size: usize,
    troubles: Items<Trouble>,
    scene: Scene,
    priorities: Priorities,
) -> Sighting {
    let tally = Tally::of(size, unsafe { troubles.as_slice() });
    tracker.observe(tally, scene, &priorities)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_tracker_shard_priority(
    duty: Duty,
    own: i32,
    condemned: Answer,
    holders: Items<Holder>,
    priorities: Priorities,
) -> i32 {
    priorities.of_shard(own, condemned, unsafe { holders.as_slice() }, duty)
}
