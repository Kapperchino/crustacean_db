use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_storage_server::{
    feed::Audience,
    moving_ranges::{self, Touch},
    pace::{Admission, LagLimits, QueueLimits, Verdict},
    replies,
    tag_pops::{Pop, Reach, Tenure},
};

use crate::{
    flow::Outcome,
    host::FlowHost,
    log_system::placement::RawTag,
    memory::{Collector, Items, Span, flagged},
};

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_rate(
    server: *const [u64; 2],
    reported: f64,
    lag: i64,
    limits: LagLimits,
) -> f64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    limits.reported_rate(&host, reported, lag)
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_penalty(
    queued: i64,
    rate: f64,
    limits: QueueLimits,
) -> f64 {
    limits.penalty(queued, rate)
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_refuses(rate: f64, admission: Admission) -> i32 {
    let host = FlowHost { id: [0; 2] };
    match admission.judge(&host, rate) {
        Verdict::Serve => 0,
        Verdict::Refuse => 1,
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_storage_answers_client(code: i32) -> i32 {
    match replies::Audience::from(ErrorCode(code)) {
        replies::Audience::Client => 1,
        replies::Audience::Server => 0,
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawTenure {
    until: i64,
    tag: RawTag,
}

impl From<&RawTenure> for Tenure {
    fn from(raw: &RawTenure) -> Self {
        Self {
            until: Version(raw.until),
            tag: raw.tag.into(),
        }
    }
}

#[repr(C)]
pub struct RawPop {
    version: i64,
    every_tag_after: i64,
    every_tag: i32,
}

#[repr(C)]
pub struct RawPopped {
    held: usize,
    every_tag_after: i64,
}

unsafe fn tenures(raw: &Items<RawTenure>) -> Vec<Tenure> {
    unsafe { raw.as_slice() }.iter().map(Tenure::from).collect()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_pop(
    pop: RawPop,
    held: Items<RawTenure>,
    every: Items<RawTenure>,
    current: RawTag,
    tags: Collector<RawTag>,
) -> RawPopped {
    let pop = Pop {
        version: Version(pop.version),
        reach: flagged(pop.every_tag, Reach::EveryTag, Reach::HeldTags),
        every_tag_after: Version(pop.every_tag_after),
    };
    let (held, every) = unsafe { (tenures(&held), tenures(&every)) };
    let popped = pop.over(&held, &every, current.into());
    tags.extend(popped.tags.into_iter().map(RawTag::from));
    RawPopped {
        held: popped.held,
        every_tag_after: popped.every_tag_after.0,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_moving_ranges_admit(
    ranges: Items<Span>,
    range: Span,
) -> Outcome {
    let ranges: Vec<KeyRange> = unsafe { ranges.as_slice() }
        .iter()
        .map(|range| unsafe { range.to_range() })
        .collect();
    let admitted = moving_ranges::admit(&ranges, &unsafe { range.to_range() });
    Outcome::from(admitted.map(|admission| match admission {
        moving_ranges::Admission::Known => 0,
        moving_ranges::Admission::Added(place) => place as u64 + 1,
    }))
}

fn affected(ranges: &[Span], touch: Touch) -> Outcome {
    let audiences = ranges
        .iter()
        .map(|range| unsafe { Audience::new(range.begin.as_slice(), range.end.as_slice()) });
    let affected = moving_ranges::affected(audiences, touch);
    Outcome::from(affected.map(|range| range.map_or(0, |range| range as u64 + 1)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_moving_ranges_key(
    ranges: Items<Span>,
    key: Items<u8>,
) -> Outcome {
    unsafe { affected(ranges.as_slice(), Touch::Key(key.as_slice())) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_moving_ranges_clear(
    ranges: Items<Span>,
    cleared: Span,
) -> Outcome {
    let (begin, end) = unsafe { (cleared.begin.as_slice(), cleared.end.as_slice()) };
    unsafe { affected(ranges.as_slice(), Touch::Clear { begin, end }) }
}
