use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::host::Operation;
use crustacean_shard_teams::metering::{
    Call, Change, Lag, LagRule, Meter, QueueNews, QueueRelief, QueueReport, QueueRule, QueueWatch,
    Reach, Reply, Rhythm, Rounds, Standing, keep_measuring, measure,
};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::flagged,
};

#[repr(C)]
pub struct RawMeter {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawRounds {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawMoment {
    at: f64,
    is_known: i32,
}

impl From<RawMoment> for Option<f64> {
    fn from(raw: RawMoment) -> Self {
        flagged(raw.is_known, Some(raw.at), None)
    }
}

impl From<Option<f64>> for RawMoment {
    fn from(moment: Option<f64>) -> Self {
        Self {
            at: moment.unwrap_or_default(),
            is_known: i32::from(moment.is_some()),
        }
    }
}

#[repr(C)]
struct RawQueueWatch {
    long_since: RawMoment,
    notified: RawMoment,
}

unsafe extern "C-unwind" {
    fn crustacean_server_meter_drop(meter: *mut RawMeter);
    fn crustacean_server_meter_listen(meter: *mut RawMeter, call: Call) -> *mut RawOperation;
    fn crustacean_server_meter_has_reply(meter: *mut RawMeter) -> i32;
    fn crustacean_server_meter_keep_metrics(meter: *mut RawMeter);
    fn crustacean_server_meter_ask_later(meter: *mut RawMeter);
    fn crustacean_server_meter_follow_interface(meter: *mut RawMeter);
    fn crustacean_server_meter_is_failed(meter: *mut RawMeter) -> i32;
    fn crustacean_server_meter_await_availability(meter: *mut RawMeter);
    fn crustacean_server_meter_ask_again(meter: *mut RawMeter);
    fn crustacean_server_meter_lag(meter: *mut RawMeter) -> Lag;
    fn crustacean_server_meter_lag_rule(meter: *mut RawMeter) -> LagRule;
    fn crustacean_server_meter_is_lagging(meter: *mut RawMeter) -> i32;
    fn crustacean_server_meter_change(meter: *mut RawMeter, change: Change);
    fn crustacean_server_meter_relieves_queues(meter: *mut RawMeter) -> i32;
    fn crustacean_server_meter_queue_size(meter: *mut RawMeter) -> i64;
    fn crustacean_server_meter_queue_rule(meter: *mut RawMeter) -> QueueRule;
    fn crustacean_server_meter_queue_watch(meter: *mut RawMeter) -> RawQueueWatch;
    fn crustacean_server_meter_keep_queue_watch(meter: *mut RawMeter, watch: RawQueueWatch);
    fn crustacean_server_meter_report_queue(
        meter: *mut RawMeter,
        news: QueueNews,
        duration: f64,
        size: i64,
    );
    fn crustacean_server_meter_raise_alarm(meter: *mut RawMeter, size: i64);

    fn crustacean_meter_rounds_drop(rounds: *mut RawRounds);
    fn crustacean_meter_rounds_rhythm(rounds: *mut RawRounds) -> Rhythm;
    fn crustacean_meter_rounds_refresh(rounds: *mut RawRounds) -> *mut RawOperation;
}

struct FlowMeter {
    host: FlowHost,
    raw: NonNull<RawMeter>,
}

impl Drop for FlowMeter {
    fn drop(&mut self) {
        unsafe { crustacean_server_meter_drop(self.raw.as_ptr()) };
    }
}

impl Meter for FlowMeter {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn listen(&self, call: Call) -> Operation<()> {
        finished(unsafe { crustacean_server_meter_listen(self.raw.as_ptr(), call) })
    }

    fn reply(&self) -> Reply {
        let has_reply = unsafe { crustacean_server_meter_has_reply(self.raw.as_ptr()) };
        flagged(has_reply, Reply::Arrived, Reply::Missing)
    }

    fn keep_metrics(&self) {
        unsafe { crustacean_server_meter_keep_metrics(self.raw.as_ptr()) };
    }

    fn ask_later(&self) {
        unsafe { crustacean_server_meter_ask_later(self.raw.as_ptr()) };
    }

    fn follow_interface(&self) {
        unsafe { crustacean_server_meter_follow_interface(self.raw.as_ptr()) };
    }

    fn reach(&self) -> Reach {
        let is_failed = unsafe { crustacean_server_meter_is_failed(self.raw.as_ptr()) };
        flagged(is_failed, Reach::Failed, Reach::Available)
    }

    fn await_availability(&self) {
        unsafe { crustacean_server_meter_await_availability(self.raw.as_ptr()) };
    }

    fn ask_again(&self) {
        unsafe { crustacean_server_meter_ask_again(self.raw.as_ptr()) };
    }

    fn lag(&self) -> Lag {
        unsafe { crustacean_server_meter_lag(self.raw.as_ptr()) }
    }

    fn lag_rule(&self) -> LagRule {
        unsafe { crustacean_server_meter_lag_rule(self.raw.as_ptr()) }
    }

    fn standing(&self) -> Standing {
        let is_lagging = unsafe { crustacean_server_meter_is_lagging(self.raw.as_ptr()) };
        flagged(is_lagging, Standing::Lagging, Standing::Timely)
    }

    fn change_standing(&self, change: Change) {
        unsafe { crustacean_server_meter_change(self.raw.as_ptr(), change) };
    }

    fn relief(&self) -> QueueRelief {
        let relieves = unsafe { crustacean_server_meter_relieves_queues(self.raw.as_ptr()) };
        flagged(relieves, QueueRelief::Enabled, QueueRelief::Disabled)
    }

    fn queue_size(&self) -> i64 {
        unsafe { crustacean_server_meter_queue_size(self.raw.as_ptr()) }
    }

    fn queue_rule(&self) -> QueueRule {
        unsafe { crustacean_server_meter_queue_rule(self.raw.as_ptr()) }
    }

    fn queue_watch(&self) -> QueueWatch {
        let raw = unsafe { crustacean_server_meter_queue_watch(self.raw.as_ptr()) };
        QueueWatch {
            long_since: raw.long_since.into(),
            notified: raw.notified.into(),
        }
    }

    fn keep_queue_watch(&self, watch: QueueWatch) {
        let watch = RawQueueWatch {
            long_since: watch.long_since.into(),
            notified: watch.notified.into(),
        };
        unsafe { crustacean_server_meter_keep_queue_watch(self.raw.as_ptr(), watch) };
    }

    fn report_queue(&self, report: QueueReport, size: i64) {
        let QueueReport { news, duration } = report;
        unsafe { crustacean_server_meter_report_queue(self.raw.as_ptr(), news, duration, size) };
    }

    fn raise_alarm(&self, size: i64) {
        unsafe { crustacean_server_meter_raise_alarm(self.raw.as_ptr(), size) };
    }
}

struct FlowRounds {
    host: FlowHost,
    raw: NonNull<RawRounds>,
}

impl Drop for FlowRounds {
    fn drop(&mut self) {
        unsafe { crustacean_meter_rounds_drop(self.raw.as_ptr()) };
    }
}

impl Rounds for FlowRounds {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn rhythm(&self) -> Rhythm {
        unsafe { crustacean_meter_rounds_rhythm(self.raw.as_ptr()) }
    }

    fn refresh(&self) -> Operation<()> {
        finished(unsafe { crustacean_meter_rounds_refresh(self.raw.as_ptr()) })
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_server_meter_hold(
    meter: NonNull<RawMeter>,
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost { id: [0, 0] };
    completion.run::<()>(measure(FlowMeter { host, raw: meter }))
}

#[exported]
pub extern "C-unwind" fn crustacean_meter_rounds_hold(
    rounds: NonNull<RawRounds>,
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost { id: [0, 0] };
    completion.run::<()>(keep_measuring(FlowRounds { host, raw: rounds }))
}
