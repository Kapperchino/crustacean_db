use crustacean_commit_proxy::batcher::{Batcher, Fullness, Limits, Position, Step, Urgency};

use crustacean_exported::exported;
const ACCEPTING: i32 = 0;
const FULL: i32 = 1;

const FIRST: i32 = 1;

const OPEN: i32 = 0;
const JOIN: i32 = 1;
const REPLACE: i32 = 2;

const SEND_NOW: i32 = 0;
const SEND_WITHIN: i32 = 1;

#[repr(C)]
pub struct RawLimits {
    transactions: usize,
    desired_bytes: i64,
    longest_transaction: i64,
    interval_from_idle: f64,
    trigger_delay: f64,
}

impl From<RawLimits> for Limits {
    fn from(limits: RawLimits) -> Self {
        Self {
            transactions: limits.transactions,
            desired_bytes: limits.desired_bytes,
            longest_transaction: limits.longest_transaction,
            interval_from_idle: limits.interval_from_idle,
            trigger_delay: limits.trigger_delay,
        }
    }
}

#[repr(C)]
pub struct Decision {
    kind: i32,
    wait: f64,
}

impl From<Step> for Decision {
    fn from(step: Step) -> Self {
        let (kind, wait) = match step {
            Step::Open { wait } => (OPEN, wait),
            Step::Join => (JOIN, 0.0),
            Step::Replace { wait } => (REPLACE, wait),
        };
        Self { kind, wait }
    }
}

impl From<Urgency> for Decision {
    fn from(urgency: Urgency) -> Self {
        let (kind, wait) = match urgency {
            Urgency::Now => (SEND_NOW, 0.0),
            Urgency::Within(wait) => (SEND_WITHIN, wait),
        };
        Self { kind, wait }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_batcher_create(limits: RawLimits) -> *mut Batcher {
    Box::into_raw(Box::new(Batcher::new(limits.into())))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_batcher_destroy(batcher: *mut Batcher) {
    drop(unsafe { Box::from_raw(batcher) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_batcher_fullness(batcher: *const Batcher) -> i32 {
    match unsafe { &*batcher }.fullness() {
        Fullness::Accepting => ACCEPTING,
        Fullness::Full => FULL,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_batcher_receive(
    batcher: *mut Batcher,
    now: f64,
    interval: f64,
    bytes: i64,
    position: i32,
) -> Decision {
    let position = match position {
        FIRST => Position::First,
        _ => Position::Anywhere,
    };
    unsafe { &mut *batcher }
        .receive(now, interval, bytes, position)
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_batcher_trigger(
    batcher: *const Batcher,
    now: f64,
) -> Decision {
    unsafe { &*batcher }.trigger(now).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_batcher_send(batcher: *mut Batcher, now: f64) {
    unsafe { &mut *batcher }.send(now);
}
