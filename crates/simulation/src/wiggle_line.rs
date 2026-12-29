use crustacean_exported::exported;
use crustacean_shard_teams::{
    roster::ServerId,
    wiggle_queue::{Candidate, Demand, Progress, Round, Setup, WiggleQueue},
};

use crate::memory::flagged;

#[repr(C)]
pub struct RawCandidate {
    created: f64,
    is_outdated: i32,
}

impl From<RawCandidate> for Candidate {
    fn from(raw: RawCandidate) -> Self {
        Self {
            setup: flagged(raw.is_outdated, Setup::Outdated, Setup::Current),
            created: raw.created,
        }
    }
}

#[repr(C)]
pub struct RawDemand {
    now: f64,
    least_age: f64,
    is_necessary: i32,
}

impl From<RawDemand> for Demand {
    fn from(raw: RawDemand) -> Self {
        let necessary = Self::Necessary {
            now: raw.now,
            least_age: raw.least_age,
        };
        flagged(raw.is_necessary, necessary, Self::Anyone)
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_wiggle_line_open() -> *mut WiggleQueue {
    Box::into_raw(Box::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_wiggle_line_close(line: *mut WiggleQueue) {
    drop(unsafe { Box::from_raw(line) });
}

#[exported]
pub extern "C-unwind" fn crustacean_wiggle_line_is_empty(line: &WiggleQueue) -> i32 {
    i32::from(line.is_empty())
}

#[exported]
pub extern "C-unwind" fn crustacean_wiggle_line_contains(
    line: &WiggleQueue,
    server: ServerId,
) -> i32 {
    i32::from(line.contains(server))
}

#[exported]
pub extern "C-unwind" fn crustacean_wiggle_line_add(
    line: &mut WiggleQueue,
    server: ServerId,
    candidate: RawCandidate,
) {
    line.add(server, candidate.into());
}

#[exported]
pub extern "C-unwind" fn crustacean_wiggle_line_update(
    line: &mut WiggleQueue,
    server: ServerId,
    candidate: RawCandidate,
) {
    line.update(server, candidate.into());
}

#[exported]
pub extern "C-unwind" fn crustacean_wiggle_line_remove(line: &mut WiggleQueue, server: ServerId) {
    line.remove(server);
}

#[exported]
pub extern "C-unwind" fn crustacean_wiggle_line_next(
    line: &mut WiggleQueue,
    demand: RawDemand,
    next: &mut ServerId,
) -> i32 {
    match line.next(demand.into()) {
        None => 0,
        Some(server) => {
            *next = server;
            1
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_wiggle_progress_begin(progress: &mut Progress, now: f64) {
    progress.begin(now);
}

#[exported]
pub extern "C-unwind" fn crustacean_wiggle_progress_finish(
    progress: &mut Progress,
    now: f64,
    line: &WiggleQueue,
) -> i32 {
    i32::from(progress.finish(now, line) == Round::Complete)
}
