use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_shard_teams::{
    team_watch::{Condition, Ward, watch_team},
    tracker::{Answer, Duty, Holder, Priorities, Trouble},
};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items, collected, written},
};

#[repr(C)]
pub struct RawVigil {
    _opaque: [u8; 0],
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct Post {
    distributor: [u64; 2],
    duty: Duty,
    is_primary: Answer,
    size: usize,
    usual_size: usize,
    priorities: Priorities,
}

#[repr(C)]
struct RawCondition {
    condemned: Answer,
    fit: Answer,
}

unsafe extern "C-unwind" {
    fn crustacean_team_vigil_drop(vigil: *mut RawVigil);
    fn crustacean_team_vigil_name(vigil: *mut RawVigil, text: Collector<Items<u8>>);
    fn crustacean_team_vigil_label(vigil: *mut RawVigil, text: Collector<Items<u8>>);
    fn crustacean_team_vigil_is_misconfigured(vigil: *mut RawVigil) -> Answer;
    fn crustacean_team_vigil_misconfigure(vigil: *mut RawVigil, misconfigured: Answer);
    fn crustacean_team_vigil_is_healthy(vigil: *mut RawVigil) -> Answer;
    fn crustacean_team_vigil_assess(vigil: *mut RawVigil, healthy: Answer);
    fn crustacean_team_vigil_priority(vigil: *mut RawVigil) -> i32;
    fn crustacean_team_vigil_prioritize(vigil: *mut RawVigil, priority: i32);
    fn crustacean_team_vigil_count_priority(vigil: *mut RawVigil, priority: i32, step: i32);
    fn crustacean_team_vigil_is_settled(vigil: *mut RawVigil) -> Answer;
    fn crustacean_team_vigil_none_healthy(vigil: *mut RawVigil) -> Answer;
    fn crustacean_team_vigil_signal_none_healthy(vigil: *mut RawVigil, none_healthy: Answer);
    fn crustacean_team_vigil_signal_none_optimal(vigil: *mut RawVigil, none_optimal: Answer);
    fn crustacean_team_vigil_count_healthy(vigil: *mut RawVigil, step: i32) -> i64;
    fn crustacean_team_vigil_count_optimal(vigil: *mut RawVigil, step: i32) -> i64;
    fn crustacean_team_vigil_describe_collection(vigil: *mut RawVigil);
    fn crustacean_team_vigil_examine(
        vigil: *mut RawVigil,
        troubles: Collector<Trouble>,
    ) -> RawCondition;
    fn crustacean_team_vigil_trust(vigil: *mut RawVigil, left: usize) -> Outcome;
    fn crustacean_team_vigil_changed(vigil: *mut RawVigil) -> *mut RawOperation;
    fn crustacean_team_vigil_mourn(vigil: *mut RawVigil);
    fn crustacean_team_vigil_stop_mourning(vigil: *mut RawVigil);
    fn crustacean_team_vigil_shards(vigil: *mut RawVigil) -> usize;
    fn crustacean_team_vigil_holders(
        vigil: *mut RawVigil,
        shard: usize,
        holders: Collector<Holder>,
    ) -> Outcome;
    fn crustacean_team_vigil_relocate(
        vigil: *mut RawVigil,
        shard: usize,
        priority: i32,
        left: usize,
    );
}

struct FlowVigil {
    host: FlowHost,
    post: Post,
    raw: NonNull<RawVigil>,
}

impl Drop for FlowVigil {
    fn drop(&mut self) {
        unsafe { crustacean_team_vigil_drop(self.raw.as_ptr()) };
    }
}

impl Ward for FlowVigil {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn duty(&self) -> Duty {
        self.post.duty
    }

    fn size(&self) -> usize {
        self.post.size
    }

    fn usual_size(&self) -> usize {
        self.post.usual_size
    }

    fn name(&self) -> String {
        written(|text| unsafe { crustacean_team_vigil_name(self.raw.as_ptr(), text) })
    }

    fn label(&self) -> String {
        written(|text| unsafe { crustacean_team_vigil_label(self.raw.as_ptr(), text) })
    }

    fn is_primary(&self) -> Answer {
        self.post.is_primary
    }

    fn priorities(&self) -> Priorities {
        self.post.priorities
    }

    fn is_misconfigured(&self) -> Answer {
        unsafe { crustacean_team_vigil_is_misconfigured(self.raw.as_ptr()) }
    }

    fn misconfigure(&self, misconfigured: Answer) {
        unsafe { crustacean_team_vigil_misconfigure(self.raw.as_ptr(), misconfigured) };
    }

    fn is_healthy(&self) -> Answer {
        unsafe { crustacean_team_vigil_is_healthy(self.raw.as_ptr()) }
    }

    fn assess(&self, healthy: Answer) {
        unsafe { crustacean_team_vigil_assess(self.raw.as_ptr(), healthy) };
    }

    fn priority(&self) -> i32 {
        unsafe { crustacean_team_vigil_priority(self.raw.as_ptr()) }
    }

    fn prioritize(&self, priority: i32) {
        unsafe { crustacean_team_vigil_prioritize(self.raw.as_ptr(), priority) };
    }

    fn count_priority(&self, priority: i32, step: i32) {
        unsafe { crustacean_team_vigil_count_priority(self.raw.as_ptr(), priority, step) };
    }

    fn is_settled(&self) -> Answer {
        unsafe { crustacean_team_vigil_is_settled(self.raw.as_ptr()) }
    }

    fn none_healthy(&self) -> Answer {
        unsafe { crustacean_team_vigil_none_healthy(self.raw.as_ptr()) }
    }

    fn signal_none_healthy(&self, none_healthy: Answer) {
        unsafe { crustacean_team_vigil_signal_none_healthy(self.raw.as_ptr(), none_healthy) };
    }

    fn signal_none_optimal(&self, none_optimal: Answer) {
        unsafe { crustacean_team_vigil_signal_none_optimal(self.raw.as_ptr(), none_optimal) };
    }

    fn count_healthy(&self, step: i32) -> i64 {
        unsafe { crustacean_team_vigil_count_healthy(self.raw.as_ptr(), step) }
    }

    fn count_optimal(&self, step: i32) -> i64 {
        unsafe { crustacean_team_vigil_count_optimal(self.raw.as_ptr(), step) }
    }

    fn describe_collection(&self) {
        unsafe { crustacean_team_vigil_describe_collection(self.raw.as_ptr()) };
    }

    fn examine(&self) -> Condition {
        let mut signs = RawCondition {
            condemned: Answer::No,
            fit: Answer::No,
        };
        let troubles = collected::<Trouble, Trouble>(|troubles| {
            signs = unsafe { crustacean_team_vigil_examine(self.raw.as_ptr(), troubles) };
        });
        Condition {
            troubles,
            condemned: signs.condemned,
            fit: signs.fit,
        }
    }

    fn trust(&self, left: usize) -> Result<(), Fault> {
        unsafe { crustacean_team_vigil_trust(self.raw.as_ptr(), left) }.finished()
    }

    fn changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_team_vigil_changed(self.raw.as_ptr()) })
    }

    fn mourn(&self) {
        unsafe { crustacean_team_vigil_mourn(self.raw.as_ptr()) };
    }

    fn stop_mourning(&self) {
        unsafe { crustacean_team_vigil_stop_mourning(self.raw.as_ptr()) };
    }

    fn shards(&self) -> usize {
        unsafe { crustacean_team_vigil_shards(self.raw.as_ptr()) }
    }

    fn holders(&self, shard: usize) -> Result<Vec<Holder>, Fault> {
        let mut outcome = Outcome::NONE;
        let holders = collected::<Holder, Holder>(|holders| {
            outcome = unsafe { crustacean_team_vigil_holders(self.raw.as_ptr(), shard, holders) };
        });
        outcome.finished().map(|()| holders)
    }

    fn relocate(&self, shard: usize, priority: i32, left: usize) {
        unsafe { crustacean_team_vigil_relocate(self.raw.as_ptr(), shard, priority, left) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_team_vigil_hold(
    vigil: NonNull<RawVigil>,
    post: Post,
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: post.distributor,
    };
    completion.run::<()>(watch_team(FlowVigil {
        host,
        post,
        raw: vigil,
    }))
}
