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

pub const COMPONENT: &str = "OldTLogServer_6_0";

pub fn edition<H: Host>() -> Edition<H> {
    Edition {
        component: COMPONENT,
        records: Records::Assumed(SpillType::Value),
        commit_loop: CommitLoop::Plain,
        running_threshold: Threshold::Lowered,
        router_reads: RouterReads::UnlimitedAtSatellites,
        refusals: Refusals::KeepSessionAge,
        deadline: DeadlineUse::WhenFounding,
        abandonment: ErrorCode::OPERATION_OBSOLETE,
        wording: Wording::Brief,
        stops: Stops::Silent,
        stream_ends: StreamEnds::Untagged,
        pop: |pop| Pops(pop.generation).request(pop.tag, pop.to).boxed_local(),
    }
}
