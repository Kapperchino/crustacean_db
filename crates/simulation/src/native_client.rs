use std::{ffi::c_void, ptr::NonNull};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_exported::exported;
use crustacean_native_client::{
    batching::{BatchPolicy, Contact, Filling, Freshness, KnownVersion, Strain, Upkeep},
    chart::{Chart, Direction, Located, Order, Prefix, Side},
    cost::{Clear, Tariff},
    patience::{Absences, Backoff, BackoffPolicy, Health, RefreshPolicy, Verdict},
    retreat::{CommitFailure, Growth, Retreat, Setback},
    throttle::{Gate, Limit, Priority, ThrottlePolicy, Throttles},
    watch::{Audience, Meeting, Outcome, Trouble, Watched},
};

use crate::memory::{Collector, Items, flagged};

type RawPlace = c_void;

unsafe extern "C-unwind" {
    fn crustacean_place_retain(place: *mut RawPlace);
    fn crustacean_place_release(place: *mut RawPlace);
}

#[derive(PartialEq)]
struct Place(NonNull<RawPlace>);

impl Place {
    unsafe fn sharing(raw: *mut RawPlace) -> Option<Self> {
        NonNull::new(raw).map(|place| {
            unsafe { crustacean_place_retain(place.as_ptr()) };
            Self(place)
        })
    }

    unsafe fn owning(raw: *mut RawPlace) -> Option<Self> {
        NonNull::new(raw).map(Self)
    }
}

impl Clone for Place {
    fn clone(&self) -> Self {
        unsafe { crustacean_place_retain(self.0.as_ptr()) };
        Self(self.0)
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        unsafe { crustacean_place_release(self.0.as_ptr()) };
    }
}

#[derive(Default)]
pub struct NativeClient {
    chart: Chart<Place>,
    absences: Absences,
    throttles: Throttles,
}

#[repr(C)]
pub struct RawLocated {
    begin: Items<u8>,
    end: Items<u8>,
    place: *mut RawPlace,
}

#[repr(C)]
pub struct Reviser {
    context: *mut c_void,
    revise: unsafe extern "C-unwind" fn(*mut c_void, *mut RawPlace) -> *mut RawPlace,
}

impl Reviser {
    fn revise(&self, place: &Place) -> Option<Place> {
        unsafe { Place::owning((self.revise)(self.context, place.0.as_ptr())) }
    }
}

fn side(before: i32) -> Side {
    flagged(before, Side::Before, Side::Containing)
}

unsafe fn prefix(raw: &Items<u8>) -> Prefix {
    Prefix(unsafe { raw.to_bytes() })
}

fn tell(located: &Located<Place>, receiver: &Collector<RawLocated>) {
    receiver.extend([RawLocated {
        begin: Items::from(located.begin.as_ref()),
        end: Items::from(located.end.as_ref()),
        place: located.place.0.as_ptr(),
    }]);
}

#[exported]
pub extern "C-unwind" fn crustacean_native_client_open() -> *mut NativeClient {
    Box::into_raw(Box::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_native_client_close(client: *mut NativeClient) {
    drop(unsafe { Box::from_raw(client) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_chart_size(client: *const NativeClient) -> i32 {
    unsafe { &*client }.chart.len() as i32
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_chart_find(
    client: *const NativeClient,
    tenant: Items<u8>,
    key: Items<u8>,
    before: i32,
    receiver: Collector<RawLocated>,
) {
    let (client, prefix, key) = unsafe { (&*client, prefix(&tenant), key.to_bytes()) };
    let stretch = client.chart.at(&prefix.absolute(&key), side(before));
    if let Some(place) = stretch.place {
        let located = Located {
            begin: stretch.begin,
            end: stretch.end,
            place,
        };
        tell(&prefix.relative(located), &receiver);
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_chart_between(
    client: *const NativeClient,
    tenant: Items<u8>,
    begin: Items<u8>,
    end: Items<u8>,
    limit: i32,
    reverse: i32,
    receiver: Collector<RawLocated>,
) {
    let (client, prefix) = unsafe { (&*client, prefix(&tenant)) };
    let begin = prefix.absolute(&unsafe { begin.to_bytes() });
    let end = prefix.absolute(&unsafe { end.to_bytes() });
    let order = Order {
        direction: flagged(reverse, Direction::Backward, Direction::Forward),
        limit,
    };
    let found = client.chart.between(&begin, &end, order);
    found
        .into_iter()
        .flatten()
        .for_each(|located| tell(&prefix.relative(located), &receiver));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_chart_insert(
    client: *mut NativeClient,
    begin: Items<u8>,
    end: Items<u8>,
    place: *mut RawPlace,
) {
    let (client, begin, end) = unsafe { (&mut *client, begin.to_bytes(), end.to_bytes()) };
    client
        .chart
        .insert(&begin, &end, unsafe { Place::sharing(place) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_chart_evict(client: *mut NativeClient, index: i32) {
    unsafe { &mut *client }.chart.evict(index as usize);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_chart_forget(
    client: *mut NativeClient,
    tenant: Items<u8>,
    key: Items<u8>,
    before: i32,
) {
    let (client, prefix, key) = unsafe { (&mut *client, prefix(&tenant), key.to_bytes()) };
    client.chart.forget(&prefix.absolute(&key), side(before));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_chart_forget_between(
    client: *mut NativeClient,
    tenant: Items<u8>,
    begin: Items<u8>,
    end: Items<u8>,
) {
    let (client, prefix) = unsafe { (&mut *client, prefix(&tenant)) };
    let absolute = |key: Items<u8>| -> Bytes { prefix.absolute(&unsafe { key.to_bytes() }) };
    client
        .chart
        .forget_between(&absolute(begin), &absolute(end));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_chart_revise(
    client: *mut NativeClient,
    reviser: Reviser,
) {
    unsafe { &mut *client }
        .chart
        .revise(|place| reviser.revise(place));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_chart_revise_between(
    client: *mut NativeClient,
    begin: Items<u8>,
    end: Items<u8>,
    reviser: Reviser,
) {
    let (client, begin, end) = unsafe { (&mut *client, begin.to_bytes(), end.to_bytes()) };
    client
        .chart
        .revise_between(&begin, &end, |place| reviser.revise(place));
}

#[repr(C)]
pub struct RawRefreshPolicy {
    now: f64,
    grace: f64,
    interval: f64,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_absence_judge(
    client: *mut NativeClient,
    endpoint: Items<u8>,
    failed: i32,
    policy: RawRefreshPolicy,
) -> i32 {
    let (client, endpoint) = unsafe { (&mut *client, endpoint.to_bytes()) };
    let health = flagged(failed, Health::OnlyEndpointFailed, Health::Reachable);
    let RawRefreshPolicy {
        now,
        grace,
        interval,
    } = policy;
    let policy = RefreshPolicy { grace, interval };
    match client.absences.judge(endpoint, health, now, &policy) {
        Verdict::Keep => 0,
        Verdict::Refresh => 1,
    }
}

#[repr(C)]
pub struct RawBackoffPolicy {
    first: f64,
    growth: f64,
    longest: f64,
}

#[exported]
pub extern "C-unwind" fn crustacean_backoff_next(
    delay: f64,
    overloaded: i32,
    policy: RawBackoffPolicy,
) -> f64 {
    let RawBackoffPolicy {
        first,
        growth,
        longest,
    } = policy;
    let policy = BackoffPolicy {
        first,
        growth,
        longest,
    };
    let mut backoff = Backoff::after(delay);
    match overloaded {
        0 => backoff.relax(&policy),
        _ => backoff.lengthen(&policy),
    }
    backoff.delay()
}

#[repr(C)]
pub struct RawThrottlePolicy {
    now: f64,
    window: f64,
    recheck_interval: f64,
}

impl From<&RawThrottlePolicy> for ThrottlePolicy {
    fn from(raw: &RawThrottlePolicy) -> Self {
        Self {
            window: raw.window,
            recheck_interval: raw.recheck_interval,
        }
    }
}

fn priority(raw: i32) -> Priority {
    match raw {
        0 => Priority::Batch,
        1 => Priority::Default,
        _ => Priority::Immediate,
    }
}

fn is_throttled(gate: Gate) -> i32 {
    i32::from(gate == Gate::Throttled)
}

#[repr(C)]
pub struct RawLimit {
    limited: i32,
    rate: f64,
    expiration: f64,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_throttle_learn(
    client: *mut NativeClient,
    level: i32,
    tag: Items<u8>,
    limit: RawLimit,
    policy: RawThrottlePolicy,
) {
    let (client, tag) = unsafe { (&mut *client, tag.to_bytes()) };
    let RawLimit {
        limited,
        rate,
        expiration,
    } = limit;
    let limit = (limited != 0).then_some(Limit { rate, expiration });
    client
        .throttles
        .learn(priority(level), tag, limit, &(&policy).into(), policy.now);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_throttle_before_request(
    client: *mut NativeClient,
    level: i32,
    tags: Items<Items<u8>>,
    policy: RawThrottlePolicy,
) -> i32 {
    let (client, tags) = unsafe { (&mut *client, tags.to_keys()) };
    let policy_in_force = ThrottlePolicy::from(&policy);
    is_throttled(client.throttles.before_request(
        priority(level),
        &tags,
        &policy_in_force,
        policy.now,
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_throttle_after_reply(
    client: *mut NativeClient,
    level: i32,
    tags: Items<Items<u8>>,
    policy: RawThrottlePolicy,
) -> i32 {
    let (client, tags) = unsafe { (&mut *client, tags.to_keys()) };
    let policy_in_force = ThrottlePolicy::from(&policy);
    is_throttled(
        client
            .throttles
            .after_reply(priority(level), &tags, &policy_in_force, policy.now),
    )
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_throttle_pause(
    client: *const NativeClient,
    level: i32,
    tags: Items<Items<u8>>,
    shortest: f64,
    policy: RawThrottlePolicy,
) -> f64 {
    let (client, tags) = unsafe { (&*client, tags.to_keys()) };
    let policy_in_force = ThrottlePolicy::from(&policy);
    client.throttles.pause(
        priority(level),
        &tags,
        shortest,
        &policy_in_force,
        policy.now,
    )
}

#[repr(C)]
pub struct RawRetreat {
    kind: i32,
    setback: i32,
}

fn setback(setback: Setback) -> i32 {
    match setback {
        Setback::Uncounted => 0,
        Setback::Conflict => 1,
        Setback::Uncertain => 2,
        Setback::Constrained => 3,
        Setback::Behind => 4,
        Setback::Throttled => 5,
        Setback::ThrottledByProxy => 6,
        Setback::TooOld => 7,
        Setback::TooNew => 8,
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_retreat(code: i32) -> RawRetreat {
    let (kind, reason) = match Retreat::from(ErrorCode(code)) {
        Retreat::Surrender => (0, Setback::Uncounted),
        Retreat::Misused => (1, Setback::Uncounted),
        Retreat::BackOff(reason) => (2, reason),
        Retreat::Pause(reason) => (3, reason),
    };
    RawRetreat {
        kind,
        setback: setback(reason),
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_commit_failure(code: i32) -> i32 {
    match CommitFailure::from(ErrorCode(code)) {
        CommitFailure::Uncertain => 0,
        CommitFailure::Expected => 1,
        CommitFailure::Unexpected => 2,
    }
}

#[repr(C)]
pub struct RawGrowth {
    factor: f64,
    longest: f64,
    longest_when_constrained: f64,
}

#[exported]
pub extern "C-unwind" fn crustacean_pause_next(pause: f64, code: i32, growth: RawGrowth) -> f64 {
    let RawGrowth {
        factor,
        longest,
        longest_when_constrained,
    } = growth;
    Growth {
        factor,
        longest,
        longest_when_constrained,
    }
    .next(pause, ErrorCode(code))
}

#[repr(C)]
pub struct RawTariff {
    page: u64,
    writes_per_read: f64,
    sample: u64,
    partial_shard: i64,
}

impl From<RawTariff> for Tariff {
    fn from(raw: RawTariff) -> Self {
        let RawTariff {
            page,
            writes_per_read,
            sample,
            partial_shard,
        } = raw;
        Self {
            page,
            writes_per_read,
            sample,
            partial_shard,
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct RawClear {
    index: i32,
    cost: u64,
}

#[exported]
pub extern "C-unwind" fn crustacean_clear_cost(
    tariff: RawTariff,
    shards: usize,
    middle_shard: f64,
) -> u64 {
    let tariff = Tariff::from(tariff);
    let bytes = tariff.cleared(shards, middle_shard);
    bytes.map_or(0, |bytes| tariff.write(bytes))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_clears_sampled(
    tariff: RawTariff,
    clears: Items<RawClear>,
    total: u64,
    chance: unsafe extern "C-unwind" fn() -> f64,
    receiver: Collector<RawClear>,
) {
    let clears = unsafe { clears.as_slice() }
        .iter()
        .map(|&RawClear { index, cost }| Clear { index, cost })
        .collect();
    let sampled = Tariff::from(tariff).sampled(clears, total, || unsafe { chance() });
    receiver.extend(
        sampled
            .into_iter()
            .map(|Clear { index, cost }| RawClear { index, cost }),
    );
}

#[exported]
pub extern "C-unwind" fn crustacean_batch_is_full(requests: usize, most_requests: usize) -> i32 {
    let policy = BatchPolicy {
        most_requests,
        longest: 0.0,
    };
    i32::from(policy.filling(requests) == Filling::Full)
}

#[exported]
pub extern "C-unwind" fn crustacean_batch_wait(wait: f64, latency: f64, longest: f64) -> f64 {
    BatchPolicy {
        most_requests: 0,
        longest,
    }
    .wait_after(wait, latency)
}

#[exported]
pub extern "C-unwind" fn crustacean_strain_has_cooled_down(
    level: i32,
    last: f64,
    cooldown: f64,
    now: f64,
) -> i32 {
    let strain = match priority(level) {
        Priority::Immediate => Strain::Exempt,
        Priority::Batch | Priority::Default => Strain::at(last),
    };
    i32::from(strain.has_cooled_down(cooldown, now))
}

#[repr(C)]
pub struct RawKnownVersion {
    version: i64,
    confirmed: f64,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_known_version_learn(
    known: &mut RawKnownVersion,
    version: i64,
    asked: f64,
) {
    let mut learned = KnownVersion {
        version: known.version,
        confirmed: known.confirmed,
    };
    learned.learn(version, asked);
    *known = RawKnownVersion {
        version: learned.version,
        confirmed: learned.confirmed,
    };
}

#[exported]
pub extern "C-unwind" fn crustacean_known_version_is_fresh(
    known: RawKnownVersion,
    longest_lag: f64,
    now: f64,
) -> i32 {
    let RawKnownVersion { version, confirmed } = known;
    i32::from(KnownVersion { version, confirmed }.is_fresh(longest_lag, now))
}

#[repr(C)]
pub struct RawContact {
    confirmed: f64,
    contacted: f64,
    delay: f64,
}

#[exported]
pub extern "C-unwind" fn crustacean_version_upkeep(
    contact: RawContact,
    longest_lag: f64,
    longest_silence: f64,
    now: f64,
) -> f64 {
    let RawContact {
        confirmed,
        contacted,
        delay,
    } = contact;
    let freshness = Freshness {
        longest_lag,
        longest_silence,
    };
    let contact = Contact {
        confirmed,
        contacted,
        delay,
    };
    match freshness.upkeep(&contact, now) {
        Upkeep::Renew => 0.0,
        Upkeep::Rest(rest) => rest,
    }
}

#[repr(C)]
pub struct RawWatched {
    present: i32,
    value: Items<u8>,
    version: i64,
}

impl RawWatched {
    unsafe fn read(&self) -> Watched {
        Watched {
            value: (self.present != 0).then(|| unsafe { self.value.to_bytes() }),
            version: self.version,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_watch_meet(
    asked: &RawWatched,
    held: Option<&RawWatched>,
) -> i32 {
    let (asked, held) = unsafe { (asked.read(), held.map(|held| held.read())) };
    match asked.meet(held.as_ref()) {
        Meeting::Start => 0,
        Meeting::Join => 1,
        Meeting::JoinAsNewest => 2,
        Meeting::Replace => 3,
        Meeting::Compare => 4,
        Meeting::AlreadyChanged => 5,
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_watch_trouble(code: i32) -> i32 {
    match Trouble::from(ErrorCode(code)) {
        Trouble::Moved => 0,
        Trouble::Overloaded => 1,
        Trouble::TimedOut => 2,
        Trouble::Fatal => 3,
    }
}

fn audience(watchers: i32) -> Audience {
    match watchers {
        1 => Audience::Abandoned,
        _ => Audience::Watched,
    }
}

fn outcome(outcome: Outcome) -> i32 {
    match outcome {
        Outcome::Deliver => 0,
        Outcome::Discard => 1,
        Outcome::AskAgain => 2,
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_watch_replied(replied: i64, held: i64, watchers: i32) -> i32 {
    outcome(Outcome::of_reply(replied, held, audience(watchers)))
}

#[exported]
pub extern "C-unwind" fn crustacean_watch_failed(code: i32, watchers: i32) -> i32 {
    outcome(Outcome::of_error(ErrorCode(code), audience(watchers)))
}
