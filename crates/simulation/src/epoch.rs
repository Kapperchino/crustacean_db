use crustacean_cluster_controller::epoch::{Backlog, Network, Tolerance};
use crustacean_exported::exported;
use futures::FutureExt;

use crate::{flow::RawCompletion, host::FlowHost};

#[repr(C)]
pub struct RawBacklog {
    old_generations: usize,
    overridden: f64,
    stopping: f64,
    slowing: f64,
    seconds_each: f64,
    calming: f64,
    calm: extern "C-unwind" fn(),
}

impl RawBacklog {
    fn backlog(&self) -> Backlog {
        Backlog {
            old_generations: self.old_generations,
            tolerance: Tolerance {
                overridden: self.overridden,
                stopping: self.stopping,
                slowing: self.slowing,
                seconds_each: self.seconds_each,
                calming: self.calming,
            },
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_hold_for_old_generations(
    raw: RawBacklog,
    completion: RawCompletion,
) -> u64 {
    let held = raw.backlog().hold(FlowHost { id: [0, 0] });
    completion.run(held.map(move |held| {
        held.map(|network| match network {
            Network::Calmed => (raw.calm)(),
            Network::Unreliable => {}
        })
    }))
}
