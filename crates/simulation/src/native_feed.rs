use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_native_client::feed::{
    cache::{Cached, Extent, Occupancy, unsaved, wanted},
    check::{Batch, FeedCheck, Side},
    route::{Follower, Member, ReplyBuffer, lowest_version, stretches},
};

use crate::memory::{Collector, Items};

#[repr(C)]
pub struct RawBatch {
    version: Version,
    content: i32,
    rollback: Version,
}

impl From<&RawBatch> for Batch {
    fn from(batch: &RawBatch) -> Self {
        match batch.content {
            0 => Self::Empty,
            1 => Self::Mutations,
            _ => Self::Rollback { to: batch.rollback },
        }
    }
}

fn side(side: i32) -> Side {
    match side {
        0 => Side::Storage,
        _ => Side::Test,
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_check_open(begin: Version) -> *mut FeedCheck {
    Box::into_raw(Box::new(FeedCheck::starting_at(begin)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_check_close(check: *mut FeedCheck) {
    drop(unsafe { Box::from_raw(check) });
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_check_pop(check: &mut FeedCheck, version: Version) {
    check.pop(version);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_check_wants(
    check: &mut FeedCheck,
    batch: RawBatch,
) -> i32 {
    i32::from(check.wants(batch.version, Batch::from(&batch)))
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_check_add(
    check: &mut FeedCheck,
    from: i32,
    version: Version,
) {
    check.add(side(from), version);
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_check_complete(check: &mut FeedCheck) {
    check.complete();
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_check_is_complete(check: &FeedCheck) -> i32 {
    i32::from(check.is_complete())
}

#[repr(C)]
pub struct RawCached {
    exists: i32,
    active: i32,
    version: Version,
    latest: Version,
    popped: Version,
}

impl From<RawCached> for Option<Cached> {
    fn from(cached: RawCached) -> Self {
        (cached.exists != 0).then_some(Cached {
            version: cached.version,
            latest: cached.latest,
            popped: cached.popped,
            occupancy: match cached.active {
                0 => Occupancy::Idle,
                _ => Occupancy::Active,
            },
        })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_unsaved(
    versions: Items<Version>,
    latest: Version,
) -> usize {
    unsaved(unsafe { versions.as_slice() }, latest).start
}

#[repr(C)]
pub struct RawExtent {
    first: usize,
    last: usize,
    ends: i32,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_wanted(
    versions: Items<Version>,
    begin: Version,
    end: Version,
) -> RawExtent {
    let (kept, ends) = match wanted(unsafe { versions.as_slice() }, begin, end) {
        Extent::Open(kept) => (kept, 0),
        Extent::Last(kept) => (kept, 1),
    };
    RawExtent {
        first: kept.start,
        last: kept.end,
        ends,
    }
}

#[repr(C)]
pub struct RawStretch {
    first: usize,
    last: usize,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_stretches(
    teams: Items<Items<Member>>,
    receiver: Collector<RawStretch>,
) {
    let teams = unsafe { teams.as_slice() }
        .iter()
        .map(|team| unsafe { team.as_slice() });
    receiver.extend(stretches(teams).into_iter().map(|stretch| RawStretch {
        first: stretch.first,
        last: stretch.last,
    }));
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_buffer(bytes: i32, smallest: i32, streams: usize) -> i32 {
    ReplyBuffer { bytes, smallest }.share(streams)
}

#[repr(C)]
pub struct RawFollower {
    created: f64,
    version: Version,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_lowest_version(
    followers: Items<RawFollower>,
    now: f64,
    grace: f64,
) -> Version {
    let followers = unsafe { followers.as_slice() }
        .iter()
        .map(|follower| Follower {
            created: follower.created,
            version: follower.version,
        });
    lowest_version(followers, now, grace)
}
