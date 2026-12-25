use crustacean_exported::exported;
use crustacean_ratekeeper::allowance::{Allowance, Backlog, Release};

use super::clock::now;

const _: () = assert!(size_of::<Allowance>() == 96);

#[exported]
pub unsafe extern "C-unwind" fn crustacean_rate_allowance_open(
    allowance: *mut Allowance,
    rate: f64,
    window: f64,
) {
    unsafe { allowance.write(Allowance::new(rate, window, now())) };
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_allowance_start_window(
    allowance: &mut Allowance,
    release: Release,
) {
    allowance.start_window(release, now());
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_allowance_admits(
    allowance: &Allowance,
    started: i64,
    count: i64,
    release: Release,
) -> i32 {
    i32::from(allowance.admits(started, count, release))
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_allowance_end_window(
    allowance: &mut Allowance,
    started: i64,
    queue_empty: i32,
    elapsed: f64,
    release: Release,
) {
    let backlog = match queue_empty {
        0 => Backlog::Waiting,
        _ => Backlog::Empty,
    };
    allowance.end_window(started, backlog, elapsed, release, now());
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_allowance_disable(allowance: &mut Allowance) {
    allowance.disable(now());
}

#[exported]
pub extern "C-unwind" fn crustacean_rate_allowance_set_rate(allowance: &mut Allowance, rate: f64) {
    allowance.set_rate(rate, now());
}
