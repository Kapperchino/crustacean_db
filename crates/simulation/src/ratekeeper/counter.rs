use crustacean_exported::exported;
use std::ffi::c_void;

use crustacean_ratekeeper::counter::{Sampling, TagCounter};

use super::tag::{RawBusyTag, RawTag};
use crate::{host::FlowHost, memory::Items};

type Counter = TagCounter<FlowHost>;

#[repr(C)]
pub struct Observer {
    context: *mut c_void,
    observe: extern "C-unwind" fn(*mut c_void, RawBusyTag),
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_counter_open(
    first: u64,
    second: u64,
    tracked: i64,
) -> *mut Counter {
    let host = FlowHost {
        id: [first, second],
    };
    Box::into_raw(Box::new(TagCounter::new(host, tracked as usize)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rate_counter_close(counter: *mut Counter) {
    drop(unsafe { Box::from_raw(counter) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rate_counter_add(
    counter: &mut Counter,
    tags: Items<RawTag>,
    cost: u64,
) {
    let tags = unsafe { tags.as_slice() };
    counter.add(tags.iter().map(|tag| unsafe { tag.name() }), cost);
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_counter_start_interval(
    counter: &mut Counter,
    sample_rate: f64,
    least_rate: i64,
    observer: Observer,
) {
    counter.start_interval(Sampling {
        sample_rate,
        least_rate,
    });
    counter
        .busiest()
        .iter()
        .for_each(|busy| (observer.observe)(observer.context, RawBusyTag::from(busy)));
}
