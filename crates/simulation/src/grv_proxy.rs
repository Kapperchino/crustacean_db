use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_grv_proxy::{
    allowance::Limits,
    lease::LeasePolicy,
    proxy::{CausalityPolicy, Proxy, Settings, TagThrottling},
    ratekeeper::{Detail, Ratekeeper, Ruling, Usage},
    recent::Span,
    request::{
        Causality, Facts, Freshness, Label, Mark, Refusal, Request, Tagging, Ticket, Urgency,
    },
    rhythm::Tempo,
    station::{Enrolment, Inquiry, Live, Metric, Reading, Stage, Station, Timing},
    strain::Throttling,
};
use crustacean_ratekeeper::{allowance::Release, gate::Quota};
use crustacean_runtime::host::Operation;
use futures::{FutureExt, TryFutureExt};

use crate::{
    calls::{Caller, RawCall, arrivals},
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::Items,
    queue::shared,
    ratekeeper::tag::RawTag,
};

type Server = Proxy<FlowHost, FlowStation, FlowRatekeeper>;
type RawProxy = c_void;
type RawInquiry = c_void;
type RawWork = c_void;
type QuotaVisitor = unsafe extern "C-unwind" fn(*mut c_void, Items<RawQuota>);

#[derive(Clone, Copy)]
#[repr(C)]
struct RawMark {
    id: [u64; 2],
    present: i32,
}

impl From<Option<Mark>> for RawMark {
    fn from(mark: Option<Mark>) -> Self {
        Self {
            id: mark.map_or([0; 2], |mark| mark.0),
            present: i32::from(mark.is_some()),
        }
    }
}

impl From<RawMark> for Option<Mark> {
    fn from(raw: RawMark) -> Self {
        (raw.present != 0).then_some(Mark(raw.id))
    }
}

#[repr(C)]
struct RawFacts {
    urgency: u32,
    risky: i32,
    known_committed: i32,
    tagged: i32,
    transactions: i64,
    asked_at: f64,
    held_for: f64,
}

impl From<RawFacts> for Facts {
    fn from(raw: RawFacts) -> Self {
        Self {
            urgency: match raw.urgency {
                0 => Urgency::Batch,
                1 => Urgency::Normal,
                _ => Urgency::Immediate,
            },
            causality: match raw.risky {
                0 => Causality::Strict,
                _ => Causality::Risky,
            },
            freshness: match raw.known_committed {
                0 => Freshness::Latest,
                _ => Freshness::KnownCommitted,
            },
            tagging: match raw.tagged {
                0 => Tagging::Untagged,
                _ => Tagging::Tagged,
            },
            transactions: raw.transactions,
            asked_at: raw.asked_at,
            held_for: raw.held_for,
        }
    }
}

#[repr(C)]
struct RawLive {
    version: i64,
    known_committed: i64,
}

#[repr(C)]
struct RawReading {
    version: i64,
    busyness: i32,
    batch_throttled: i32,
    normal_throttled: i32,
}

impl From<Reading> for RawReading {
    fn from(reading: Reading) -> Self {
        let (batch_throttled, normal_throttled) = match reading.throttling {
            Throttling::Unthrottled => (0, 0),
            Throttling::Batch => (1, 0),
            Throttling::Everything => (1, 1),
        };
        Self {
            version: reading.version.0,
            busyness: reading.busyness,
            batch_throttled,
            normal_throttled,
        }
    }
}

#[repr(C)]
struct RawUsage {
    transactions: i64,
    batch_transactions: i64,
    version: i64,
    detailed: i32,
}

#[repr(C)]
struct RawRuling {
    rate: f64,
    batch_rate: f64,
    lease: f64,
}

#[repr(C)]
struct RawLabel {
    tag: RawTag,
    count: u32,
}

impl RawLabel {
    unsafe fn to_label(&self) -> Label {
        Label {
            tag: unsafe { self.tag.name() }.to_tag(),
            count: self.count,
        }
    }
}

#[repr(C)]
struct RawQuota {
    tag: RawTag,
    rate: f64,
}

impl RawQuota {
    unsafe fn to_quota(&self) -> Quota {
        Quota {
            tag: unsafe { self.tag.name() }.to_tag(),
            rate: self.rate,
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_grv_facts(call: *mut RawCall) -> RawFacts;
    fn crustacean_grv_enter(call: *mut RawCall);
    fn crustacean_grv_label(call: *mut RawCall) -> RawLabel;
    fn crustacean_grv_note_throttling(call: *mut RawCall, waited: f64);
    fn crustacean_grv_attach(call: *mut RawCall, mark: RawMark) -> RawMark;
    fn crustacean_grv_refuse(call: *mut RawCall, refusal: u32);
    fn crustacean_grv_employ(proxy: *mut RawProxy, work: *mut RawWork);
    fn crustacean_grv_change(proxy: *mut RawProxy) -> *mut RawOperation;
    fn crustacean_grv_is_enrolled(proxy: *mut RawProxy) -> i32;
    fn crustacean_grv_proxies(proxy: *mut RawProxy) -> usize;
    fn crustacean_grv_is_hurried() -> i32;
    fn crustacean_grv_load() -> f64;
    fn crustacean_grv_confirm(proxy: *mut RawProxy, mark: RawMark) -> *mut RawOperation;
    fn crustacean_grv_inquire(
        proxy: *mut RawProxy,
        calls: Items<*mut RawCall>,
        mark: RawMark,
    ) -> *mut RawInquiry;
    fn crustacean_grv_trace(mark: RawMark, stage: u32);
    fn crustacean_grv_count(proxy: *mut RawProxy, metric: u32, amount: i64);
    fn crustacean_grv_time(proxy: *mut RawProxy, timing: u32, seconds: f64);
    fn crustacean_grv_inquiry_ask(inquiry: *mut RawInquiry) -> *mut RawOperation;
    fn crustacean_grv_inquiry_live(inquiry: *mut RawInquiry) -> RawLive;
    fn crustacean_grv_inquiry_reply(
        inquiry: *mut RawInquiry,
        call: *mut RawCall,
        reading: RawReading,
    );
    fn crustacean_grv_inquiry_drop(inquiry: *mut RawInquiry);
    fn crustacean_rate_source(proxy: *mut RawProxy, id: *mut u64) -> i32;
    fn crustacean_rate_ask(proxy: *mut RawProxy, usage: RawUsage) -> *mut RawOperation;
    fn crustacean_rate_ruling(proxy: *mut RawProxy) -> RawRuling;
    fn crustacean_rate_adopt(
        proxy: *mut RawProxy,
        detailed: i32,
        quotas: *mut c_void,
        learn: QuotaVisitor,
    );
    fn crustacean_rate_expire(proxy: *mut RawProxy);
}

pub struct ReadCaller(Caller);

impl Request for ReadCaller {
    fn facts(&self) -> Facts {
        unsafe { crustacean_grv_facts(self.0.raw()) }.into()
    }

    fn enter(&self) {
        unsafe { crustacean_grv_enter(self.0.raw()) };
    }

    fn label(&self) -> Label {
        unsafe { crustacean_grv_label(self.0.raw()).to_label() }
    }

    fn note_throttling(&self, waited: f64) {
        unsafe { crustacean_grv_note_throttling(self.0.raw(), waited) };
    }

    fn attach(&self, mark: Option<Mark>) -> Option<Mark> {
        unsafe { crustacean_grv_attach(self.0.raw(), mark.into()) }.into()
    }

    fn refuse(self, refusal: Refusal) {
        unsafe { crustacean_grv_refuse(self.0.raw(), refusal as u32) };
    }
}

pub struct FlowStation(*mut RawProxy);

impl Station for FlowStation {
    type Request = ReadCaller;
    type Inquiry = FlowInquiry;

    fn employ(&self, work: Operation<()>) {
        unsafe { crustacean_grv_employ(self.0, Box::into_raw(Box::new(work)).cast()) };
    }

    fn next_change(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_change(self.0) })
    }

    fn enrolment(&self) -> Enrolment {
        match unsafe { crustacean_grv_is_enrolled(self.0) } {
            0 => Enrolment::Pending,
            _ => Enrolment::Enrolled,
        }
    }

    fn proxies(&self) -> usize {
        unsafe { crustacean_grv_proxies(self.0) }
    }

    fn is_hurried(&self) -> bool {
        unsafe { crustacean_grv_is_hurried() != 0 }
    }

    fn load(&self) -> f64 {
        unsafe { crustacean_grv_load() }
    }

    fn confirm_epoch(&self, mark: Option<Mark>) -> Operation<()> {
        finished(unsafe { crustacean_grv_confirm(self.0, mark.into()) })
    }

    fn inquire(&self, tickets: &[Ticket<ReadCaller>], mark: Option<Mark>) -> FlowInquiry {
        let calls: Vec<*mut RawCall> = tickets
            .iter()
            .map(|ticket| ticket.request.0.raw())
            .collect();
        let inquiry =
            unsafe { crustacean_grv_inquire(self.0, Items::from(calls.as_slice()), mark.into()) };
        FlowInquiry(NonNull::new(inquiry).expect("an inquiry was made"))
    }

    fn trace(&self, mark: Mark, stage: Stage) {
        unsafe { crustacean_grv_trace(Some(mark).into(), stage as u32) };
    }

    fn count(&self, metric: Metric, amount: i64) {
        let code = match metric {
            Metric::Asked => 0,
            Metric::Answered => 1,
            Metric::Refused => 2,
            Metric::Throttled => 3,
            Metric::Batches => 4,
            Metric::Entered(urgency) => 5 + urgency as u32,
            Metric::Left(urgency) => 8 + urgency as u32,
        };
        unsafe { crustacean_grv_count(self.0, code, amount) };
    }

    fn time(&self, timing: Timing, seconds: f64) {
        let code = match timing {
            Timing::EpochConfirmation => 0,
            Timing::VersionReply => 1,
            Timing::Queue(urgency) => 2 + urgency as u32,
            Timing::Answer(urgency) => 5 + urgency as u32,
        };
        unsafe { crustacean_grv_time(self.0, code, seconds) };
    }
}

pub struct FlowInquiry(NonNull<RawInquiry>);

impl Drop for FlowInquiry {
    fn drop(&mut self) {
        unsafe { crustacean_grv_inquiry_drop(self.0.as_ptr()) };
    }
}

impl Inquiry<ReadCaller> for FlowInquiry {
    fn live(&self) -> Operation<Live> {
        let inquiry = self.0;
        finished(unsafe { crustacean_grv_inquiry_ask(inquiry.as_ptr()) })
            .map_ok(move |()| {
                let live = unsafe { crustacean_grv_inquiry_live(inquiry.as_ptr()) };
                Live {
                    version: Version(live.version),
                    known_committed: Version(live.known_committed),
                }
            })
            .boxed_local()
    }

    fn reply(&self, request: ReadCaller, reading: Reading) {
        unsafe { crustacean_grv_inquiry_reply(self.0.as_ptr(), request.0.raw(), reading.into()) };
    }
}

pub struct FlowRatekeeper(*mut RawProxy);

impl Ratekeeper for FlowRatekeeper {
    fn name(&self) -> Option<String> {
        let mut id = [0; 2];
        let exists = unsafe { crustacean_rate_source(self.0, id.as_mut_ptr()) };
        (exists != 0).then(|| format!("{:016x}", id[0]))
    }

    fn ask(&self, usage: Usage) -> Operation<Ruling> {
        let proxy = self.0;
        let usage = RawUsage {
            transactions: usage.transactions,
            batch_transactions: usage.batch_transactions,
            version: usage.version.0,
            detailed: detailed(usage.detail),
        };
        finished(unsafe { crustacean_rate_ask(proxy, usage) })
            .map_ok(move |()| {
                let ruling = unsafe { crustacean_rate_ruling(proxy) };
                Ruling {
                    rates: Limits {
                        normal: ruling.rate,
                        batch: ruling.batch_rate,
                    },
                    lease: ruling.lease,
                }
            })
            .boxed_local()
    }

    fn adopt(&self, detail: Detail) -> Option<Vec<Quota>> {
        unsafe extern "C-unwind" fn learn(learned: *mut c_void, quotas: Items<RawQuota>) {
            let quotas = unsafe { quotas.as_slice() }
                .iter()
                .map(|quota| unsafe { quota.to_quota() })
                .collect();
            unsafe { *learned.cast::<Option<Vec<Quota>>>() = Some(quotas) };
        }
        let mut learned: Option<Vec<Quota>> = None;
        unsafe {
            crustacean_rate_adopt(self.0, detailed(detail), (&raw mut learned).cast(), learn);
        }
        learned
    }

    fn expire(&self) {
        unsafe { crustacean_rate_expire(self.0) };
    }
}

fn detailed(detail: Detail) -> i32 {
    i32::from(detail == Detail::Everything)
}

#[repr(C)]
pub struct GrvOptions {
    id: [u64; 2],
    queue_limit: i64,
    most_requests: usize,
    recheck: f64,
    shortest_interval: f64,
    longest_interval: f64,
    latency_fraction: f64,
    smoothing: f64,
    lease: f64,
    shortest_confirmation: f64,
    most_confirmations: usize,
    always_risky: i32,
    throttles_tags: i32,
    tolerated_strain: f64,
    detail_interval: f64,
    recent_seconds: f64,
    recent_buckets: usize,
    busyness_scale: i32,
    longest_throttling: f64,
    release: Release,
}

impl From<&GrvOptions> for Settings {
    fn from(options: &GrvOptions) -> Self {
        Self {
            queue_limit: options.queue_limit,
            most_requests: options.most_requests,
            recheck: options.recheck,
            tempo: Tempo {
                shortest: options.shortest_interval,
                longest: options.longest_interval,
                latency_fraction: options.latency_fraction,
                smoothing: options.smoothing,
            },
            lease: LeasePolicy {
                duration: options.lease,
                shortest_interval: options.shortest_confirmation,
                most_pending: options.most_confirmations,
            },
            causality: match options.always_risky {
                0 => CausalityPolicy::AsRequested,
                _ => CausalityPolicy::AlwaysRisky,
            },
            tag_throttling: match options.throttles_tags {
                0 => TagThrottling::ByClients,
                _ => TagThrottling::ByProxy,
            },
            release: options.release,
            longest_throttling: options.longest_throttling,
            tolerated_strain: options.tolerated_strain,
            detail_interval: options.detail_interval,
            recent: Span {
                seconds: options.recent_seconds,
                buckets: options.recent_buckets,
            },
            busyness_scale: options.busyness_scale,
        }
    }
}

#[repr(C)]
pub struct RawGauges {
    immediate: i64,
    normal: i64,
    batch: i64,
    processed_normal: f64,
    processed_batch: f64,
    normal_limit: f64,
    batch_limit: f64,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_grv_create(
    proxy: *mut RawProxy,
    options: GrvOptions,
) -> *const Server {
    Rc::into_raw(Proxy::new(
        FlowHost { id: options.id },
        FlowStation(proxy),
        FlowRatekeeper(proxy),
        Settings::from(&options),
    ))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_grv_destroy(proxy: *const Server) {
    drop(unsafe { Rc::from_raw(proxy) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_grv_gauges(proxy: *const Server) -> RawGauges {
    let gauges = unsafe { shared(proxy) }.gauges();
    RawGauges {
        immediate: gauges.queued.immediate,
        normal: gauges.queued.normal,
        batch: gauges.queued.batch,
        processed_normal: gauges.processed_normal,
        processed_batch: gauges.processed_batch,
        normal_limit: gauges.limits.normal,
        batch_limit: gauges.limits.batch,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_grv_serve(
    proxy: *const Server,
    requests: *mut RawOperation,
    completion: RawCompletion,
) -> u64 {
    let requests = unsafe { arrivals(requests, ReadCaller) };
    completion.run(unsafe { shared(proxy) }.serve(requests))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_grv_work(
    work: *mut RawWork,
    completion: RawCompletion,
) -> u64 {
    completion.run(*unsafe { Box::from_raw(work.cast::<Operation<()>>()) })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_grv_keep_lease(
    proxy: *const Server,
    completion: RawCompletion,
) -> u64 {
    completion.run(unsafe { shared(proxy) }.keep_lease())
}
