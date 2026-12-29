use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ffi::CStr,
    hash::{DefaultHasher, Hash, Hasher},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_grv_proxy::{
    allowance::Limits,
    ratekeeper::{Detail, Ratekeeper, Ruling, Usage},
    request::{
        Causality, Facts, Freshness, Label, Mark, Refusal, Request, Tagging, Ticket, Urgency,
    },
    station::{Enrolment, Inquiry, Live, Metric, Reading, Stage, Station, Timing},
    strain::Throttling,
};
use crustacean_native_network::service::{Asked, Caller, Place};
use crustacean_ratekeeper::{gate::Quota, tag::Tag};
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::{Host, Operation},
    shared::Shared,
};
use crustacean_wire::{
    domain::Flag,
    greeting::ProtocolVersion,
    interface::{
        common::{SpanContext, VersionVector},
        log_system::LogSystemConfig,
        master::{LiveCommittedVersionReply, LiveCommittedVersionRequest},
        proxy::{
            GetReadVersionReply, GetReadVersionRequest, HealthMetricsReply, TagThrottle,
            ThrottleLimits,
        },
        ratekeeper::{
            HealthMetrics, PriorityThrottles, RateInfoReply, RateInfoRequest, ThrottledTagCount,
            TransactionPriority,
        },
    },
    streaming::Streamed,
    uid::Uid,
};
use futures::FutureExt;

use crate::{
    counters::Counters,
    epoch::confirm_epoch,
    histograms::Histogram,
    household::Household,
    insistence::{insist, unless_gone},
    samples::{LatencyBands, LatencySample},
    traces::{attach, trace},
    voice::Voice,
};

const DEBUGGED: &CStr = c"TransactionDebug";
const RISKY: u32 = 1;
const KNOWN_COMMITTED: u32 = 4;
const IMMEDIATE: u32 = 15 << 24;
const NORMAL: u32 = 8 << 24;
const BATCH: u32 = 1 << 24;
const NO_SPAN: SpanContext = SpanContext {
    trace: Uid {
        first: 0,
        second: 0,
    },
    span: 0,
    flags: 0,
};

pub const COUNTERS: [&CStr; 15] = [
    c"TxnRequestIn",
    c"TxnRequestOut",
    c"TxnRequestErrors",
    c"TxnStartIn",
    c"TxnStartOut",
    c"TxnStartBatch",
    c"TxnSystemPriorityStartIn",
    c"TxnSystemPriorityStartOut",
    c"TxnBatchPriorityStartIn",
    c"TxnBatchPriorityStartOut",
    c"TxnDefaultPriorityStartIn",
    c"TxnDefaultPriorityStartOut",
    c"TxnThrottled",
    c"UpdatesFromRatekeeper",
    c"LeaseTimeouts",
];
const UPDATES: usize = 13;
const TIMEOUTS: usize = 14;

struct Limited {
    priority: TransactionPriority,
    tag: Bytes,
    rate: f64,
    expiration: f64,
}

pub struct Samples {
    pub normal_queue: Rc<LatencySample>,
    pub batch_queue: Rc<LatencySample>,
    pub normal: Rc<LatencySample>,
    pub batch: Rc<LatencySample>,
}

impl Samples {
    pub fn new(id: Uid, now: f64) -> Self {
        Self {
            normal_queue: LatencySample::new(c"DefaultTxnGRVTimeInQueue", id, now),
            batch_queue: LatencySample::new(c"BatchTxnGRVTimeInQueue", id, now),
            normal: LatencySample::new(c"GRVLatencyMetrics", id, now),
            batch: LatencySample::new(c"GRVBatchLatencyMetrics", id, now),
        }
    }

    pub fn all(&self) -> [Rc<LatencySample>; 4] {
        [
            &self.normal_queue,
            &self.batch_queue,
            &self.normal,
            &self.batch,
        ]
        .map(Rc::clone)
    }
}

pub struct Booth {
    pub household: Rc<Household>,
    pub voice: Voice,
    pub master: Place,
    pub crew: Crew,
    pub logs: RefCell<Option<Rc<LogSystemConfig>>>,
    pub counters: Rc<Counters>,
    pub samples: Samples,
    pub bands: RefCell<Option<Rc<LatencyBands>>>,
    pub middle_shard: Cell<i64>,
    confirmations: Rc<Histogram>,
    version_replies: Rc<Histogram>,
    pub allowed: Cell<Limits>,
    pub health: RefCell<HealthMetrics>,
    pub detailed_health: RefCell<HealthMetrics>,
    tags: RefCell<BTreeMap<Bytes, u64>>,
    limited: RefCell<Rc<Vec<Limited>>>,
    rate: RefCell<Option<RateInfoReply>>,
}

pub fn healthy() -> HealthMetrics {
    HealthMetrics {
        worst_storage_queue: 0,
        worst_storage_durability_lag: 0,
        worst_log_queue: 0,
        tps_limit: 0.0,
        batch_limited: Flag::Off,
        storage: Vec::new(),
        log_queues: Vec::new(),
        limiting_storage_queue: 0,
        limiting_storage_durability_lag: 0,
    }
}

pub fn told(health: &HealthMetrics) -> HealthMetricsReply {
    let version = ProtocolVersion::PLAIN.0.to_le_bytes();
    HealthMetricsReply {
        serialized: [&version[..], &health.streamed()].concat().into(),
    }
}

impl Booth {
    pub fn new(household: &Rc<Household>, voice: Voice, master: Place) -> Self {
        let now = voice.now();
        Self {
            household: household.clone(),
            master,
            crew: Crew::default(),
            logs: RefCell::default(),
            counters: Rc::new(Counters::named(&COUNTERS)),
            samples: Samples::new(voice.id, now),
            bands: RefCell::default(),
            middle_shard: Cell::new(household.tuning.least_shard),
            confirmations: household
                .histograms
                .times("GrvProxy", "GrvConfirmEpochLive"),
            version_replies: household
                .histograms
                .times("GrvProxy", "GrvGetCommittedVersionRpc"),
            allowed: Cell::default(),
            health: RefCell::new(healthy()),
            detailed_health: RefCell::new(healthy()),
            tags: RefCell::default(),
            limited: RefCell::default(),
            rate: RefCell::default(),
            voice,
        }
    }

    fn add(&self, index: usize, amount: i64) {
        self.counters.add(self.voice.now(), index, amount);
    }

    fn is_listed(&self) -> bool {
        let news = self.household.news.get();
        news.is_some_and(|news| {
            let mut proxies = news.0.client.grv_proxies.iter();
            proxies.any(|proxy| proxy.get_read_version.endpoint.token == self.voice.id)
        })
    }

    fn learn(&self, health: HealthMetrics, detail: Detail) {
        let everything = detail == Detail::Everything;
        if everything {
            self.detailed_health.replace(health.clone());
        }
        self.health.replace_with(|known| {
            let (storage, log_queues) = match everything {
                true => (health.storage.clone(), health.log_queues.clone()),
                false => (known.storage.clone(), known.log_queues.clone()),
            };
            HealthMetrics {
                storage,
                log_queues,
                ..health
            }
        });
    }

    fn limit(&self, throttles: Vec<PriorityThrottles>) {
        let now = self.voice.now();
        let limited = throttles.into_iter().flat_map(|throttled| {
            let priority = throttled.priority;
            let throttles = throttled.throttles.into_iter();
            throttles.map(move |TagThrottle { tag, limits }| Limited {
                priority,
                tag,
                rate: limits.tps_rate,
                expiration: now + limits.expiration,
            })
        });
        self.limited.replace(Rc::new(limited.collect()));
    }
}

fn urgency(flags: u32) -> Urgency {
    match flags {
        flags if flags & IMMEDIATE == IMMEDIATE => Urgency::Immediate,
        flags if flags & NORMAL == NORMAL => Urgency::Normal,
        flags if flags & BATCH == BATCH => Urgency::Batch,
        _ => Urgency::Normal,
    }
}

pub fn tag(text: &Bytes) -> Tag {
    let mut hasher = DefaultHasher::new();
    text.hash(&mut hasher);
    Tag::new(text.clone(), hasher.finish())
}

fn debug_id(mark: Option<Mark>) -> Option<Uid> {
    mark.map(|Mark([first, second])| Uid { first, second })
}

pub struct ReadCall {
    booth: Rc<Booth>,
    request: GetReadVersionRequest,
    caller: Caller<GetReadVersionReply>,
    asked_at: f64,
    held_for: Cell<f64>,
}

impl ReadCall {
    pub fn new(booth: &Rc<Booth>, asked: Asked<GetReadVersionRequest>) -> Self {
        Self {
            booth: booth.clone(),
            request: asked.request,
            caller: asked.caller,
            asked_at: booth.voice.timer(),
            held_for: Cell::new(0.0),
        }
    }

    fn priority(&self) -> TransactionPriority {
        match urgency(self.request.flags) {
            Urgency::Immediate => TransactionPriority::Immediate,
            Urgency::Normal => TransactionPriority::Default,
            Urgency::Batch => TransactionPriority::Batch,
        }
    }
}

impl Request for ReadCall {
    fn facts(&self) -> Facts {
        let flags = self.request.flags;
        Facts {
            urgency: urgency(flags),
            causality: match flags & RISKY {
                0 => Causality::Strict,
                _ => Causality::Risky,
            },
            freshness: match flags & KNOWN_COMMITTED {
                0 => Freshness::Latest,
                _ => Freshness::KnownCommitted,
            },
            tagging: match self.request.tags.is_empty() {
                true => Tagging::Untagged,
                false => Tagging::Tagged,
            },
            transactions: i64::from(self.request.transaction_count),
            asked_at: self.asked_at,
            held_for: self.held_for.get(),
        }
    }

    fn enter(&self) {
        let mut tags = self.booth.tags.borrow_mut();
        self.request.tags.iter().for_each(|counted| {
            *tags.entry(counted.tag.clone()).or_default() += u64::from(counted.count);
        });
        self.request.debug_id.into_iter().for_each(|id| {
            let location = "GrvProxyServer.queueTransactionStartRequests.Before";
            trace(&self.booth.voice, DEBUGGED, id, location);
        });
    }

    fn label(&self) -> Label {
        let counted = &self.request.tags[0];
        Label {
            tag: tag(&counted.tag),
            count: counted.count,
        }
    }

    fn note_throttling(&self, waited: f64) {
        self.held_for.set(waited);
    }

    fn attach(&self, mark: Option<Mark>) -> Option<Mark> {
        self.request.debug_id.map_or(mark, |id| {
            let to = debug_id(mark).unwrap_or_else(Uid::random);
            attach(&self.booth.voice, c"TransactionAttachID", id, to);
            Some(Mark([to.first, to.second]))
        })
    }

    fn refuse(self, refusal: Refusal) {
        let answer = match refusal {
            Refusal::NoRoom => {
                let kind = match urgency(self.request.flags) {
                    Urgency::Immediate => c"ProxyGRVThresholdExceededSystem",
                    Urgency::Normal => c"ProxyGRVThresholdExceededDefault",
                    Urgency::Batch => c"ProxyGRVThresholdExceededBatch",
                };
                let exceeded = Event::new(Severity::Alarm, kind).unnamed();
                self.booth
                    .voice
                    .report(exceeded.repeated(Repetition::OncePerMinute));
                ErrorCode::GRV_PROXY_MEMORY_LIMIT_EXCEEDED
            }
            Refusal::BatchThrottled => ErrorCode::BATCH_TRANSACTION_THROTTLED,
            Refusal::TagThrottled => ErrorCode::PROXY_TAG_THROTTLED,
        };
        self.caller.answer(Err(answer));
    }
}

pub struct Question {
    booth: Rc<Booth>,
    live: Shared<LiveCommittedVersionReply>,
    latest: Rc<RefCell<Option<LiveCommittedVersionReply>>>,
    limited: Rc<Vec<Limited>>,
    middle_shard: i64,
}

impl Question {
    fn throttles(&self, call: &ReadCall) -> Vec<TagThrottle> {
        let (now, priority) = (self.booth.voice.now(), call.priority());
        let applying = self.limited.iter().filter(|limited| {
            let mut tags = call.request.tags.iter();
            limited.priority == priority
                && limited.expiration > now
                && limited.rate != f64::MAX
                && tags.any(|counted| counted.tag == limited.tag)
        });
        applying
            .map(|limited| TagThrottle {
                tag: limited.tag.clone(),
                limits: ThrottleLimits {
                    tps_rate: limited.rate,
                    expiration: limited.expiration - now,
                },
            })
            .collect()
    }
}

impl Inquiry<ReadCall> for Question {
    fn live(&self) -> Operation<Live> {
        let (live, latest) = (self.live.promised(), self.latest.clone());
        async move {
            let reply = live.await?;
            let told = Live {
                version: reply.version,
                known_committed: reply.minimum_known_committed,
            };
            latest.replace(Some(reply));
            Ok(told)
        }
        .boxed_local()
    }

    fn reply(&self, call: ReadCall, reading: Reading) {
        let latest = self.latest.borrow();
        let locked = latest.as_ref().map_or(Flag::Off, |latest| latest.locked);
        let metadata_version = latest
            .as_ref()
            .and_then(|latest| latest.metadata_version.clone());
        let [default_throttled, batch_throttled] = match reading.throttling {
            Throttling::Unthrottled => [Flag::Off, Flag::Off],
            Throttling::Batch => [Flag::Off, Flag::On],
            Throttling::Everything => [Flag::On, Flag::On],
        };
        let reply = GetReadVersionReply {
            process_busy_time: reading.busyness,
            version: reading.version,
            locked,
            metadata_version,
            tag_throttles: self.throttles(&call),
            mid_shard_size: self.middle_shard,
            default_throttled,
            batch_throttled,
            version_vector: VersionVector::at(Version::NONE),
            proxy: self.booth.voice.id,
            tag_throttled_duration: call.held_for.get(),
        };
        call.caller.answer(Ok(reply));
    }
}

pub struct Shift(pub Rc<Booth>);

impl Drop for Shift {
    fn drop(&mut self) {
        self.0.crew.dismiss();
    }
}

#[derive(Clone)]
pub struct Counterpart(pub Rc<Booth>);

impl Station for Counterpart {
    type Request = ReadCall;
    type Inquiry = Question;

    fn employ(&self, work: Operation<()>) {
        self.0.crew.add(work);
    }

    fn next_change(&self) -> Operation<()> {
        self.0.household.news.next_change().boxed_local()
    }

    fn enrolment(&self) -> Enrolment {
        match self.0.is_listed() {
            true => Enrolment::Enrolled,
            false => Enrolment::Pending,
        }
    }

    fn proxies(&self) -> usize {
        let news = self.0.household.news.get();
        news.map_or(0, |news| news.0.client.grv_proxies.len())
    }

    fn is_hurried(&self) -> bool {
        false
    }

    fn load(&self) -> f64 {
        self.0.household.busyness.get()
    }

    fn confirm_epoch(&self, mark: Option<Mark>) -> Operation<()> {
        let network = self.0.household.network.clone();
        let logs = self.0.logs.borrow().clone();
        async move {
            let logs = logs.ok_or_else(|| Fault::violated("the log servers are known"))?;
            confirm_epoch(&network, &logs, debug_id(mark)).await
        }
        .boxed_local()
    }

    fn inquire(&self, _tickets: &[Ticket<ReadCall>], mark: Option<Mark>) -> Question {
        let booth = self.0.clone();
        let network = booth.household.network.clone();
        let asked = insist(network, booth.master, move |reply| {
            LiveCommittedVersionRequest {
                debug_id: debug_id(mark),
                reply,
                span: NO_SPAN,
                max_version: Version::NONE,
            }
        });
        let limited = booth.limited.borrow().clone();
        Question {
            live: Shared::launch(asked),
            latest: Rc::default(),
            limited,
            middle_shard: booth.middle_shard.get(),
            booth,
        }
    }

    fn trace(&self, Mark([first, second]): Mark, stage: Stage) {
        let location = match stage {
            Stage::Asking => "GrvProxyServer.transactionStarter.AskLiveCommittedVersionFromMaster",
            Stage::EpochConfirmed => "GrvProxyServer.getLiveCommittedVersion.confirmEpochLive",
            Stage::Answered => "GrvProxyServer.getLiveCommittedVersion.After",
        };
        trace(&self.0.voice, DEBUGGED, Uid { first, second }, location);
    }

    fn count(&self, metric: Metric, amount: i64) {
        let counters: &[usize] = match metric {
            Metric::Asked => &[0],
            Metric::Answered => &[1],
            Metric::Refused => &[2],
            Metric::Throttled => &[12],
            Metric::Batches => &[5],
            Metric::Entered(Urgency::Immediate) => &[3, 6],
            Metric::Entered(Urgency::Batch) => &[3, 8],
            Metric::Entered(Urgency::Normal) => &[3, 10],
            Metric::Left(Urgency::Immediate) => &[4, 7],
            Metric::Left(Urgency::Batch) => &[4, 9],
            Metric::Left(Urgency::Normal) => &[4, 11],
        };
        counters
            .iter()
            .for_each(|counter| self.0.add(*counter, amount));
    }

    fn time(&self, timing: Timing, seconds: f64) {
        let samples = &self.0.samples;
        let banded = || {
            let bands = self.0.bands.borrow();
            let now = self.0.voice.now();
            bands.iter().for_each(|bands| bands.add(now, seconds));
        };
        match timing {
            Timing::Queue(Urgency::Normal) => samples.normal_queue.add(seconds),
            Timing::Queue(Urgency::Batch) => samples.batch_queue.add(seconds),
            Timing::Answer(Urgency::Batch) => samples.batch.add(seconds),
            Timing::Answer(Urgency::Normal) => {
                samples.normal.add(seconds);
                banded();
            }
            Timing::Answer(Urgency::Immediate) => banded(),
            Timing::EpochConfirmation => self.0.confirmations.sample_seconds(seconds),
            Timing::VersionReply => self.0.version_replies.sample_seconds(seconds),
            Timing::Queue(Urgency::Immediate) => {}
        }
    }
}

impl Ratekeeper for Counterpart {
    fn name(&self) -> Option<String> {
        let news = self.0.household.news.get()?;
        let ratekeeper = news.0.ratekeeper.as_ref();
        ratekeeper.map(|ratekeeper| ratekeeper.id.abbreviated().to_string())
    }

    fn ask(&self, usage: Usage) -> Operation<Ruling> {
        let booth = self.0.clone();
        let news = booth.household.news.get();
        let place = news.and_then(|news| {
            let ratekeeper = news.0.ratekeeper.as_ref();
            let host = booth.household.network.station();
            ratekeeper.map(|ratekeeper| host.place(&ratekeeper.get_rate_info))
        });
        let tags = booth.tags.take().into_iter();
        let throttled_tags: Vec<ThrottledTagCount> = tags
            .map(|(tag, count)| ThrottledTagCount { tag, count })
            .collect();
        async move {
            let place = place.ok_or_else(|| Fault::violated("a ratekeeper is asked"))?;
            let network = booth.household.network.clone();
            let answer = insist(network, place, |reply| RateInfoRequest {
                requester: booth.voice.id,
                released_transactions: usage.transactions,
                released_batch_transactions: usage.batch_transactions,
                version: usage.version,
                throttled_tags: throttled_tags.clone(),
                detailed: match usage.detail {
                    Detail::Everything => Flag::On,
                    Detail::Summary => Flag::Off,
                },
                reply,
            });
            let reply = unless_gone(answer.await).await?;
            let ruling = Ruling {
                rates: Limits {
                    normal: reply.transaction_rate,
                    batch: reply.batch_transaction_rate,
                },
                lease: reply.lease_duration,
            };
            booth.rate.replace(Some(reply));
            Ok(ruling)
        }
        .boxed_local()
    }

    fn adopt(&self, detail: Detail) -> Option<Vec<Quota>> {
        let rate = self.0.rate.take()?;
        self.0.allowed.set(Limits {
            normal: rate.transaction_rate,
            batch: rate.batch_transaction_rate,
        });
        self.0.add(UPDATES, 1);
        self.0.learn(rate.health, detail);
        let throttles = rate.client_throttles.into_iter();
        throttles.for_each(|throttles| self.0.limit(throttles));
        rate.proxy_throttles.map(|rates| {
            let rates = rates.iter().map(|rated| Quota {
                tag: tag(&rated.tag),
                rate: rated.rate,
            });
            rates.collect()
        })
    }

    fn expire(&self) {
        self.0.add(TIMEOUTS, 1);
        let expired = Event::new(Severity::Warning, c"GrvProxyRateLeaseExpired");
        self.0
            .voice
            .report(expired.repeated(Repetition::OncePerFiveSeconds));
    }
}
