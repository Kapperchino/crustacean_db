use crustacean_core::error::ErrorCode;
use crustacean_log::{
    edition::{
        CommitLoop, DeadlineUse, Edition, Records, Refusals, RouterReads, Stops, StreamEnds,
        Threshold, Wording,
    },
    generation::SpillType,
};
use crustacean_runtime::host::Host;
use futures::FutureExt;

use crate::pop::Pops;

pub const COMPONENT: &str = "OldTLogServer_6_2";

pub fn edition<H: Host>() -> Edition<H> {
    Edition {
        component: COMPONENT,
        records: Records::Assumed(SpillType::Reference),
        commit_loop: CommitLoop::Plain,
        running_threshold: Threshold::Lowered,
        router_reads: RouterReads::LimitedEverywhere,
        refusals: Refusals::KeepSessionAge,
        deadline: DeadlineUse::Never,
        abandonment: ErrorCode::TIMED_OUT,
        wording: Wording::Full,
        stops: Stops::Silent,
        stream_ends: StreamEnds::Untagged,
        pop: |pop| Pops(pop.generation).request(pop.tag, pop.to).boxed_local(),
    }
}
