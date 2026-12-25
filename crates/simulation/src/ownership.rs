use crustacean_blob::{
    evaluation::Stamp,
    fence::{Change, Claim, Extent, Holding, Lock, Outcome, Request, Resumption},
    inheritance::{Heir, Stage, Step},
    lineage::GranuleId,
    opening::{Bid, Files, Lease, Opening},
};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_exported::exported;

use crate::{
    granule::{Sink, answer},
    memory::Items,
};

#[repr(u32)]
pub enum RawOutcome {
    Applied,
    Outranked,
    Repeated,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_assignment_change(
    holdings: Items<Holding>,
    request: Request,
    stamp: Stamp,
    cancelled: Sink<usize>,
    kept: Sink<usize>,
) -> RawOutcome {
    let change = Change::new(unsafe { holdings.as_slice() }, request, stamp);
    cancelled.give(&change.cancelled);
    match change.outcome {
        Outcome::Applied => RawOutcome::Applied,
        Outcome::Outranked(newer) => {
            kept.give(&newer);
            RawOutcome::Outranked
        }
        Outcome::Repeated(same) => {
            kept.give(&[same]);
            RawOutcome::Repeated
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_lock_claim(proposed: Stamp, previous: Stamp) -> Claim {
    Claim::new(proposed, previous)
}

#[exported]
pub extern "C-unwind" fn crustacean_lock_check(ours: Stamp, owner: Stamp, lock: &mut Lock) -> i32 {
    answer(Lock::new(ours, owner), |standing| *lock = standing)
}

#[exported]
pub extern "C-unwind" fn crustacean_assignment_resume(
    holding: &Holding,
    extent: Extent,
    stamp: Stamp,
) -> Resumption {
    holding.resume(extent, stamp)
}

#[repr(C)]
pub struct RawHeir {
    id: GranuleId,
    stage: u32,
}

impl TryFrom<&RawHeir> for Heir {
    type Error = ErrorCode;

    fn try_from(raw: &RawHeir) -> Result<Self, ErrorCode> {
        Stage::new(raw.stage).map(|stage| Self { id: raw.id, stage })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inheritance_step(
    heirs: Items<RawHeir>,
    heir: GranuleId,
    next: u32,
    step: &mut Step,
) -> i32 {
    let heirs: Result<Vec<Heir>, ErrorCode> = unsafe { heirs.as_slice() }
        .iter()
        .map(Heir::try_from)
        .collect();
    let taken = heirs.and_then(|heirs| Step::new(&heirs, heir, Stage::new(next)?));
    answer(taken, |taken| *step = taken)
}

#[repr(C)]
pub struct RawFiles {
    snapshot: i64,
    delta: i64,
}

fn recorded(version: i64) -> Option<Version> {
    (version >= 0).then_some(Version(version))
}

#[exported]
pub extern "C-unwind" fn crustacean_opening_new(
    bid: &Bid,
    lease: Option<&Lease>,
    recorded: Option<&GranuleId>,
    opening: &mut Opening,
) -> i32 {
    answer(Opening::new(bid, lease, recorded.copied()), |opened| {
        *opening = opened
    })
}

#[exported]
pub extern "C-unwind" fn crustacean_opening_durable(
    files: Files,
    last: &RawFiles,
    durable: &mut i64,
) -> i32 {
    answer(
        Opening::durable(files, recorded(last.snapshot), recorded(last.delta)),
        |version| *durable = version.map_or(-1, |version| version.0),
    )
}
