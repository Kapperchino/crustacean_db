use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_exported::exported;
use crustacean_native_client::feed::{
    cache::{Cached, Extent, Occupancy, Opening, Reading, Recording, opening, unsaved, wanted},
    check::{Batch, FeedCheck, Mismatch, Side, Verdict},
    cursor::{Cursor, Reply},
    merge::Merge,
    route::{
        FeedTrouble, Follower, Headway, Member, ReplyBuffer, falls_back_to_transaction,
        lowest_version, stretches,
    },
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

#[repr(C)]
pub struct RawVerdict {
    differs: i32,
    storage: Version,
    test: Version,
    matches: i64,
    last_match: Version,
    popped: Version,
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
pub extern "C-unwind" fn crustacean_feed_check_end(check: &mut FeedCheck, from: i32) {
    check.end(side(from));
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_check_ended(check: &mut FeedCheck, from: i32) -> i32 {
    i32::from(check.has_ended(side(from)))
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_check_lacks(check: &mut FeedCheck, from: i32) -> i32 {
    i32::from(check.wants_more(side(from)))
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_check_awaits_test(check: &FeedCheck) -> i32 {
    i32::from(check.is_waiting_for_test())
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_check_complete(check: &mut FeedCheck) {
    check.complete();
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_check_is_complete(check: &FeedCheck) -> i32 {
    i32::from(check.is_complete())
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_check_compare(check: &mut FeedCheck) -> RawVerdict {
    let (differs, pair) = match check.compare() {
        Verdict::Alike => (
            0,
            Mismatch {
                storage: Version::NONE,
                test: Version::NONE,
            },
        ),
        Verdict::Different(pair) => (1, pair),
    };
    RawVerdict {
        differs,
        storage: pair.storage,
        test: pair.test,
        matches: check.matches(),
        last_match: check.last_match(),
        popped: check.popped(),
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_cursor_open(begin: Version, end: Version) -> *mut Cursor {
    Box::into_raw(Box::new(Cursor::over(begin, end)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_cursor_close(cursor: *mut Cursor) {
    drop(unsafe { Box::from_raw(cursor) });
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_cursor_next(cursor: &Cursor) -> Version {
    cursor.next()
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_cursor_finished(cursor: &Cursor) -> i32 {
    i32::from(cursor.is_finished())
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_cursor_at_latest(cursor: &Cursor) -> i32 {
    i32::from(cursor.is_at_latest())
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_cursor_reach_latest(cursor: &mut Cursor) {
    cursor.reach_latest();
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_cursor_greeting(
    cursor: &Cursor,
    batches: usize,
    first_mutations: usize,
    first: Version,
) -> i32 {
    i32::from(cursor.is_greeting(Reply {
        batches,
        first_mutations,
        first,
    }))
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_cursor_takes(cursor: &Cursor, version: Version) -> i32 {
    i32::from(cursor.takes(version))
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_cursor_pass(cursor: &mut Cursor, version: Version) {
    cursor.pass(version);
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_cursor_pass_empty(
    cursor: &mut Cursor,
    sent: Version,
    reached: Version,
) {
    cursor.pass_empty(sent, reached);
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_cursor_take_empty(cursor: &mut Cursor) -> Version {
    cursor.take_last_empty().unwrap_or(Version::NONE)
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_merge_open() -> *mut Merge {
    Box::into_raw(Box::new(Merge::default()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_merge_close(merge: *mut Merge) {
    drop(unsafe { Box::from_raw(merge) });
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_merge_offer(
    merge: &mut Merge,
    stream: usize,
    version: Version,
) {
    merge.offer(stream, version);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_merge_round(
    merge: &mut Merge,
    receiver: Collector<usize>,
) -> Version {
    merge.next_round().map_or(Version::NONE, |round| {
        receiver.extend(round.streams);
        round.version
    })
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
pub unsafe extern "C-unwind" fn crustacean_feed_opening(cached: RawCached, begin: Version) -> i32 {
    match opening(cached.into(), begin) {
        Opening::Popped => 0,
        Opening::ReadDisk => 1,
        Opening::Skip => 2,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_recording(
    cached: RawCached,
    original_begin: Version,
    begin: Version,
    end: Version,
) -> i32 {
    let reading = Reading {
        original_begin,
        begin,
        end,
    };
    match reading.recording(cached.into()) {
        Recording::Create => 0,
        Recording::Continue => 1,
        Recording::Restart => 2,
        Recording::Decline => 3,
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

#[exported]
pub extern "C-unwind" fn crustacean_feed_trouble(code: i32) -> i32 {
    match FeedTrouble::from(ErrorCode(code)) {
        FeedTrouble::Popped => 0,
        FeedTrouble::Cancelled => 1,
        FeedTrouble::Moved | FeedTrouble::Crowded => 2,
        FeedTrouble::Finished => 3,
        FeedTrouble::Fatal => 4,
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_pause(
    code: i32,
    last_begin: Version,
    begin: Version,
    previous: f64,
    shortest: f64,
) -> f64 {
    let headway = Headway::between(last_begin, begin);
    FeedTrouble::from(ErrorCode(code)).pause(headway, previous, shortest)
}

#[exported]
pub extern "C-unwind" fn crustacean_feed_pop_falls_back(code: i32) -> i32 {
    i32::from(falls_back_to_transaction(ErrorCode(code)))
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
