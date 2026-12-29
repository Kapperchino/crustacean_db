use std::ffi::c_void;

use crustacean_core::{tag::Locality, version::Version};
use crustacean_exported::exported;
use crustacean_log_system::{
    durability::Durable,
    ending::{Ending, Recovery, Recruiter, extra_locks, router_stages},
    history::Uid,
    takeover::{Assessment, Kept, Region, Site},
};
use crustacean_runtime::host::Host;

use crate::{
    host::FlowHost,
    log_system::{
        durability::RawReply,
        history::{RawHistory, UNKNOWN, known, reach},
    },
    memory::Items,
};

#[repr(C)]
pub struct RawRegion {
    start: i64,
    local: i32,
    elsewhere: i32,
    locality: i8,
}

impl From<&RawRegion> for Region {
    fn from(region: &RawRegion) -> Self {
        Self {
            locality: Locality(region.locality),
            reach: reach(region.local),
            start: Version(region.start),
            site: match region.elsewhere {
                0 => Site::Here,
                _ => Site::Elsewhere,
            },
        }
    }
}

const WHOLE: i32 = -1;

#[repr(C)]
pub struct RawKept {
    generation: i32,
    set: i32,
    begin: i64,
    end: i64,
}

impl From<Kept> for RawKept {
    fn from(kept: Kept) -> Self {
        match kept {
            Kept::Whole(generation) => Self {
                generation: generation as i32,
                set: WHOLE,
                begin: UNKNOWN,
                end: UNKNOWN,
            },
            Kept::Reduced(reduced) => Self {
                generation: reduced.origin.generation as i32,
                set: reduced.origin.set as i32,
                begin: reduced.begin.0,
                end: reduced.end.0,
            },
        }
    }
}

type Keep = extern "C-unwind" fn(*mut c_void, RawKept);

#[exported]
pub unsafe extern "C-unwind" fn crustacean_take_over(
    id: Uid,
    generations: Items<Items<RawRegion>>,
    context: *mut c_void,
    keep: Keep,
) {
    let generations: Vec<Vec<Region>> = unsafe { generations.as_slice() }
        .iter()
        .map(|regions| {
            let regions = unsafe { regions.as_slice() };
            regions.iter().map(Region::from).collect()
        })
        .collect();
    let assessment = Assessment::of(&generations);
    FlowHost { id: id.0 }.report(assessment.event());
    assessment.takeover.into_iter().for_each(|takeover| {
        let latest = RawKept {
            generation: takeover.latest.generation as i32,
            set: takeover.latest.set as i32,
            begin: UNKNOWN,
            end: UNKNOWN,
        };
        keep(context, latest);
        let old = takeover.old.into_iter().map(RawKept::from);
        old.for_each(|kept| keep(context, kept));
    });
}

#[repr(C)]
pub struct RawRecovery {
    recover_at: i64,
    known_committed: i64,
    known_committed_everywhere: i64,
}

impl From<Recovery> for RawRecovery {
    fn from(recovery: Recovery) -> Self {
        Self {
            recover_at: recovery.recover_at.0,
            known_committed: recovery.known_committed.0,
            known_committed_everywhere: recovery.known_committed_everywhere.0,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ending_revise(
    end: i64,
    known_committed: i64,
    durable: Items<RawReply>,
) -> RawRecovery {
    let durable: Vec<Durable> = unsafe { durable.as_slice() }
        .iter()
        .map(|reply| Durable {
            known_committed: Version(reply.known_committed),
            end: Version(reply.end),
        })
        .collect();
    let mut ending = Ending {
        end: known(end),
        known_committed: Version(known_committed),
    };
    let recovery = ending.revise(&durable);
    let version = |version: Option<Version>| version.map_or(UNKNOWN, |version| version.0);
    RawRecovery {
        recover_at: version(recovery.map(|recovery| recovery.recover_at)),
        known_committed: ending.known_committed.0,
        known_committed_everywhere: version(
            recovery.map(|recovery| recovery.known_committed_everywhere),
        ),
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_extra_locks(
    history: &RawHistory,
    context: *mut c_void,
    lock: extern "C-unwind" fn(*mut c_void, i32, i32),
) {
    let history = unsafe { history.view() };
    extra_locks(&history).into_iter().for_each(|origin| {
        lock(context, origin.generation as i32, origin.set as i32);
    });
}

#[derive(Clone, Copy)]
#[repr(i32)]
#[allow(dead_code)]
pub enum RawRecruiter {
    Primary,
    Remote,
}

impl From<RawRecruiter> for Recruiter {
    fn from(recruiter: RawRecruiter) -> Self {
        match recruiter {
            RawRecruiter::Primary => Self::Primary,
            RawRecruiter::Remote => Self::Remote,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_router_stages(
    history: &RawHistory,
    start: i64,
    recruiter: RawRecruiter,
    context: *mut c_void,
    stage: extern "C-unwind" fn(*mut c_void, i32, i64),
) {
    let history = unsafe { history.view() };
    router_stages(&history, Version(start), recruiter.into())
        .into_iter()
        .for_each(|found| stage(context, found.generation as i32, found.start.0));
}
