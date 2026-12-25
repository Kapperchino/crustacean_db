use crustacean_exported::exported;
use crustacean_ratekeeper::{
    quota_throttler::QuotaThrottler,
    quotas::{QuotaKnobs, Quotas},
    ratekeeper::{Ratekeeper, RatekeeperKnobs},
    tag_throttler::{TagKnobs, TagThrottler},
    throttler::Throttler,
    uid::Uid,
};

use super::{
    cluster::RawDatabase,
    world::{FlowWorld, RawWorld},
};
use crate::{flow::RawCompletion, host::FlowHost};

#[repr(C)]
pub struct RawRatekeeper {
    id: Uid,
    world: *mut RawWorld,
    database: *mut RawDatabase,
    knobs: RatekeeperKnobs,
    tag_knobs: TagKnobs,
    quota_knobs: QuotaKnobs,
    has_quotas: i32,
}

#[exported]
pub extern "C-unwind" fn crustacean_ratekeeper_run(
    raw: &RawRatekeeper,
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost { id: raw.id.0 };
    let world = FlowWorld::owning(raw.world, raw.database);
    let throttler = match raw.has_quotas {
        0 => Throttler::Tags(TagThrottler::new(
            host.clone(),
            world.clone(),
            raw.tag_knobs,
        )),
        _ => {
            let spared_zones = raw.knobs.rate.spared_machines as usize;
            let quotas = Quotas::new(host.clone(), raw.quota_knobs, spared_zones);
            Throttler::Quotas(QuotaThrottler::new(host.clone(), world.clone(), quotas))
        }
    };
    completion.run(Ratekeeper::new(raw.id, host, world, raw.knobs, throttler).run())
}
