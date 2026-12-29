use std::ffi::CStr;

use crustacean_runtime::{event::Event, host::Host};
use crustacean_wire::uid::Uid;

fn event(kind: &'static CStr, Uid { first, second }: Uid) -> Event {
    Event::info(kind).about([first, second])
}

pub fn trace(host: &impl Host, kind: &'static CStr, id: Uid, location: &'static str) {
    let traced = event(kind, id)
        .detail(c"MonotonicTime", format!("{:.6}", host.now()))
        .detail(c"Location", location);
    host.report(traced);
}

pub fn attach(host: &impl Host, kind: &'static CStr, id: Uid, to: Uid) {
    let to = to.abbreviated().to_string();
    host.report(event(kind, id).detail(c"To", to));
}
