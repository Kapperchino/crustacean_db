use crustacean_exported::exported;
use crustacean_shard_movement::{
    distribution_switch::{Answer, Distribution, Request},
    identity::Id,
};

use crate::memory::flagged;

#[repr(C)]
pub struct RawSwitch {
    holder: Id,
    is_on: i32,
}

#[exported]
pub extern "C-unwind" fn crustacean_distribution_switch(
    raw: &mut RawSwitch,
    wanted: i32,
    snapshot: &Id,
) -> i32 {
    let mut distribution = flagged(
        raw.is_on,
        Distribution::On,
        Distribution::OffFor(raw.holder),
    );
    let request = flagged(wanted, Request::TurnOn, Request::TurnOff);
    let answer = distribution.switch(request, *snapshot);
    *raw = match distribution {
        Distribution::On => RawSwitch {
            holder: Id::NONE,
            is_on: 1,
        },
        Distribution::OffFor(holder) => RawSwitch { holder, is_on: 0 },
    };
    i32::from(answer == Answer::Switched)
}
