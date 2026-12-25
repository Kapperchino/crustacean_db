use std::{
    cell::{Cell, RefCell},
    cmp::{Ordering, Reverse},
    collections::BTreeSet,
    ffi::CStr,
};

use bytes::Bytes;
use crustacean_runtime::event::{Event, Reporter, Severity};

use crate::{
    backlog::{Buffer, Folding, Shortage},
    smoother::{greater, lesser},
    tracker::{LogTracker, StorageTracker},
    uid::Uid,
    world::Locality,
};

const WARNING_INTERVAL: f64 = 5.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Reason {
    Unlimited,
    StorageWriteQueue,
    StorageWriteBandwidth,
    StorageReadableBehind,
    LogWriteBandwidth,
    LogWriteQueue,
    StorageSpace,
    StorageSpaceRatio,
    LogSpace,
    LogSpaceRatio,
    StorageDurabilityLag,
    StorageListFetchFailed,
    BlobWorkerLag,
    BlobWorkerMissing,
}

impl Reason {
    fn unexplained() -> Event {
        Event::info(c"RatekeeperLimitReasonDetails").by(Reporter::Nobody)
    }

    pub fn details(self) -> Event {
        Self::unexplained().detail(c"Reason", self as i64)
    }

    pub fn details_after(self, role: &'static CStr, server: Uid) -> Event {
        Self::unexplained()
            .detail(role, server.brief())
            .detail(c"Reason", self as i64)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Limitation {
    pub tps: f64,
    pub reason: Reason,
    pub culprit: Uid,
}

impl Limitation {
    pub const NONE: Self = Self {
        tps: f64::INFINITY,
        reason: Reason::Unlimited,
        culprit: Uid::NONE,
    };

    pub fn lowered_to(self, other: Self) -> Self {
        match other.tps < self.tps {
            true => other,
            false => self,
        }
    }

    pub fn at_least(self, tps: f64) -> Self {
        Self {
            tps: greater(self.tps, tps),
            ..self
        }
    }

    pub fn at_most(self, tps: f64) -> Self {
        Self {
            tps: lesser(self.tps, tps),
            ..self
        }
    }
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct LimitKnobs {
    pub storage: Buffer,
    pub log: Buffer,
    pub version_difference: f64,
    pub durability_lag: i64,
    pub blob_lag: f64,
    pub least_rate: f64,
    pub most_rate: f64,
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct RateKnobs {
    pub normal: LimitKnobs,
    pub batch: LimitKnobs,
    pub folding: Folding,
    pub transaction_size: f64,
    pub transactions_per_byte: f64,
    pub least_space: i64,
    pub least_space_ratio: f64,
    pub readable_versions: i64,
    pub versions_per_second: i64,
    pub initial_lag_multiplier: f64,
    pub lag_reduction: f64,
    pub lag_increase: f64,
    pub lag_leeway: i64,
    pub default_rate: f64,
    pub list_timeout: f64,
    pub explanation_odds: f64,
    pub spared_machines: i32,
    pub least_samples: i32,
    pub most_samples: i32,
    pub explanations: Explanations,
}

impl RateKnobs {
    pub fn window(&self) -> f64 {
        self.readable_versions as f64 / self.versions_per_second as f64 + 2.0
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum Explanations {
    #[default]
    Omitted,
    Sampled,
}

#[derive(Clone, Debug)]
pub enum Step {
    Event(Event),
    Observation(Uid),
}

#[derive(Debug, Default)]
pub struct Journal {
    explanations: Explanations,
    steps: RefCell<Vec<Step>>,
}

impl Journal {
    pub fn new(explanations: Explanations) -> Self {
        Self {
            explanations,
            steps: RefCell::default(),
        }
    }

    pub fn note(&self, event: impl Fn() -> Event) {
        match self.explanations {
            Explanations::Omitted => {}
            Explanations::Sampled => self.warn(event()),
        }
    }

    pub fn warn(&self, event: Event) {
        self.steps.borrow_mut().push(Step::Event(event));
    }

    pub fn observe(&self, storage: Uid) {
        self.steps.borrow_mut().push(Step::Observation(storage));
    }

    pub fn into_steps(self) -> Vec<Step> {
        self.steps.into_inner()
    }
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Figures {
    pub tps_limit: f64,
    pub released_tps: f64,
    pub tps_basis: f64,
    pub culprit: Uid,
    pub grv_proxies: u64,
    pub worst_free_space_storage: i64,
    pub worst_free_space_log: i64,
    pub worst_storage_queue: i64,
    pub limiting_storage_queue: i64,
    pub worst_log_queue: i64,
    pub disk_usage: i64,
    pub worst_version_lag: i64,
    pub limiting_version_lag: i64,
    pub worst_durability_lag: i64,
    pub limiting_durability_lag: i64,
    pub reason: Reason,
    pub storage_servers: i32,
    pub logs: i32,
    pub supply: Supply,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Supply {
    Batch,
    Normal,
}

#[derive(Debug)]
pub struct Exemption {
    machines: BTreeSet<Option<Bytes>>,
    most: usize,
}

impl Exemption {
    pub fn new(most: usize) -> Self {
        Self {
            machines: BTreeSet::new(),
            most,
        }
    }

    pub fn includes(&self, locality: &Locality) -> bool {
        self.machines.contains(&locality.zone)
    }

    fn covers(&mut self, locality: &Locality) -> bool {
        match self.machines.len() < self.most {
            true => {
                self.machines.insert(locality.zone.clone());
                true
            }
            false => self.includes(locality),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct StorageVerdict<'a> {
    pub limitation: Limitation,
    pub locality: &'a Locality,
    pub spare: i64,
    pub queue: i64,
    pub lag: i64,
}

#[derive(Clone, Copy, Debug)]
pub struct Selected {
    pub limitation: Limitation,
    pub queue: i64,
}

fn by_rate(first: &&StorageVerdict<'_>, second: &&StorageVerdict<'_>) -> Ordering {
    first
        .limitation
        .tps
        .partial_cmp(&second.limitation.tps)
        .unwrap_or(Ordering::Equal)
}

pub fn select_storage(verdicts: &[StorageVerdict<'_>], exemption: &mut Exemption) -> Selected {
    let scarce = verdicts
        .iter()
        .map(|verdict| verdict.limitation)
        .filter(|limitation| {
            matches!(
                limitation.reason,
                Reason::StorageSpace | Reason::StorageSpaceRatio
            )
        })
        .fold(Limitation::NONE, Limitation::lowered_to);
    let mut ordered: Vec<&StorageVerdict<'_>> = verdicts.iter().collect();
    ordered.sort_by(by_rate);
    ordered
        .iter()
        .take_while(|verdict| verdict.limitation.tps < scarce.tps)
        .find(|verdict| !exemption.covers(verdict.locality))
        .map_or(
            Selected {
                limitation: scarce,
                queue: 0,
            },
            |verdict| Selected {
                limitation: Limitation {
                    tps: verdict.limitation.tps,
                    ..ordered[0].limitation
                },
                queue: verdict.queue,
            },
        )
}

#[derive(Clone, Copy, Debug)]
pub struct Straggler {
    pub id: Uid,
    pub lag: i64,
}

pub fn select_lag(verdicts: &[StorageVerdict<'_>], most_spared: usize) -> Option<Straggler> {
    let mut exemption = Exemption::new(most_spared);
    let mut ordered: Vec<&StorageVerdict<'_>> = verdicts.iter().collect();
    ordered.sort_by_key(|verdict| Reverse(verdict.lag));
    ordered
        .iter()
        .find(|verdict| !exemption.covers(verdict.locality))
        .map(|verdict| Straggler {
            id: verdict.limitation.culprit,
            lag: verdict.lag,
        })
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum History {
    Short,
    Sufficient { most: f64 },
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LagLimit {
    last_lag: i64,
    tps: f64,
}

impl Default for LagLimit {
    fn default() -> Self {
        Self {
            last_lag: 0,
            tps: f64::INFINITY,
        }
    }
}

impl LagLimit {
    pub fn last_lag(&self) -> i64 {
        self.last_lag
    }

    pub fn adapt(
        &mut self,
        lag: i64,
        history: History,
        target: i64,
        knobs: &RateKnobs,
    ) -> Option<f64> {
        let is_set = self.tps != f64::INFINITY;
        let (tps, imposed) = match history {
            History::Sufficient { most } if lag > target => {
                let base = match is_set {
                    true => self.tps,
                    false => knobs.initial_lag_multiplier * most,
                };
                let tps = match lag > self.last_lag {
                    true => knobs.lag_reduction * base,
                    false => base,
                };
                (tps, Some(tps))
            }
            _ if is_set && lag > target - knobs.lag_leeway => (knobs.lag_increase * self.tps, None),
            _ => (f64::INFINITY, None),
        };
        *self = Self { last_lag: lag, tps };
        imposed
    }
}

#[derive(Clone, Copy, Debug)]
pub struct LogVerdict {
    pub id: Uid,
    pub queue: i64,
    pub spare: i64,
    pub limitation: Limitation,
}

#[derive(Clone, Copy, Debug)]
struct Relief {
    smoothed: f64,
    share: f64,
}

#[derive(Debug)]
pub struct Scene<'a> {
    pub knobs: &'a RateKnobs,
    pub limits: &'a LimitKnobs,
    pub journal: &'a Journal,
    pub basis: f64,
    pub now: f64,
    pub last_warning: Cell<f64>,
}

impl Scene<'_> {
    pub fn judge_storage<'t>(&self, id: Uid, storage: &'t StorageTracker) -> StorageVerdict<'t> {
        let Self {
            knobs, basis, now, ..
        } = *self;
        let backlog = &storage.backlog;
        let wanted = self.limits.storage;
        let room = backlog.room(wanted, knobs, now);
        let reason = match room.shortage {
            Shortage::None => Reason::StorageWriteBandwidth,
            Shortage::Space => Reason::StorageSpace,
            Shortage::SpaceRatio => Reason::StorageSpaceRatio,
        };
        if room.shortage != Shortage::None {
            self.journal.note(|| {
                reason
                    .details()
                    .detail(c"SSID", id.brief())
                    .detail(c"SSSmoothTotalSpace", backlog.capacity(now))
                    .detail(c"SSSmoothFreeSpace", backlog.available(now))
                    .detail(c"TargetBytes", room.buffer.target)
                    .detail(c"LimitsStorageTargetBytes", wanted.target)
                    .detail(c"MinFreeSpace", room.reserve)
            });
        }
        self.journal.observe(id);
        let queue = backlog.queue(now);
        let strain = room.buffer.strain(queue);
        let input_rate = backlog.input_rate(now);
        let write_rate = room.buffer.write_rate(knobs.window());
        let sustained = Limitation {
            tps: lesser(
                basis * write_rate / greater(1.0e-8, input_rate),
                write_rate * knobs.transactions_per_byte,
            ),
            reason,
            culprit: id,
        };
        let limitation = (strain > 0.0 && input_rate > 0.0)
            .then(|| self.relief(backlog.durable_rate(now), input_rate, strain))
            .filter(|relief| basis * relief.share < sustained.tps)
            .map_or(sustained, |Relief { smoothed, share }| {
                let tps = basis * share;
                match reason {
                    Reason::StorageWriteBandwidth => {
                        self.journal.note(|| {
                            Reason::StorageWriteQueue
                                .details()
                                .detail(c"FromReason", reason as i64)
                                .detail(c"SSID", id.brief())
                                .detail(c"SSSmoothTotalSpace", backlog.capacity(now))
                                .detail(c"LimitsStorageTargetBytes", wanted.target)
                                .detail(c"LimitsStorageSpringBytes", wanted.spring)
                                .detail(c"SSSmoothFreeSpace", backlog.available(now))
                                .detail(c"MinFreeSpace", room.reserve)
                                .detail(c"SSLastReplyBytesInput", backlog.last().input)
                                .detail(c"SSSmoothDurableBytes", backlog.durable(now))
                                .detail(c"StorageQueue", queue)
                                .detail(c"TargetBytes", room.buffer.target)
                                .detail(c"SpringBytes", room.buffer.spring)
                                .detail(c"SSVerySmoothDurableBytesRate", backlog.durable_rate(now))
                                .detail(c"SmoothedRate", smoothed)
                                .detail(c"X", share)
                                .detail(c"ActualTps", basis)
                                .detail(c"Lim", tps)
                                .detail(c"LimitTps", sustained.tps)
                                .detail(c"InputRate", input_rate)
                                .detail(c"TargetRateRatio", strain)
                        });
                        Limitation {
                            tps,
                            reason: Reason::StorageWriteQueue,
                            culprit: id,
                        }
                    }
                    _ => Limitation { tps, ..sustained },
                }
            });
        StorageVerdict {
            limitation,
            locality: &storage.locality,
            spare: room.spare,
            queue,
            lag: storage.durability_lag(now),
        }
    }

    pub fn judge_log(
        &self,
        id: Uid,
        log: &LogTracker,
        readable_delay: f64,
        current: Limitation,
    ) -> LogVerdict {
        let Self {
            knobs, basis, now, ..
        } = *self;
        let backlog = &log.backlog;
        let last = backlog.last();
        let wanted = self.limits.log;
        let room = backlog.room(wanted, knobs, now);
        let own_reason = match room.shortage {
            Shortage::None => Reason::LogWriteQueue,
            Shortage::Space => Reason::LogSpace,
            Shortage::SpaceRatio => Reason::LogSpaceRatio,
        };
        if room.shortage != Shortage::None {
            self.journal.note(|| {
                own_reason
                    .details_after(c"TLogID", id)
                    .detail(c"TLSmoothFreeSpace", backlog.available(now))
                    .detail(c"TLSmoothTotalSpace", backlog.capacity(now))
                    .detail(c"LimitsLogTargetBytes", wanted.target)
                    .detail(c"TargetBytes", room.buffer.target)
                    .detail(c"MinFreeSpace", room.reserve)
            });
        }
        let queue = backlog.queue(now);
        let current = match last.input - last.durable > last.space.free - room.reserve / 2 {
            true => {
                self.warn_of_space(id);
                Limitation {
                    tps: 0.0,
                    reason: Reason::LogSpace,
                    culprit: id,
                }
            }
            false => current,
        };
        let own_strain = room.buffer.strain(queue);
        let (strain, reason) = match readable_delay > own_strain {
            true => {
                self.journal.note(|| {
                    Reason::StorageReadableBehind
                        .details_after(c"TLogID", id)
                        .detail(c"TLSmoothFreeSpace", backlog.available(now))
                        .detail(c"TLSmoothTotalSpace", backlog.capacity(now))
                        .detail(c"LimitsLogSpringBytes", wanted.spring)
                        .detail(c"LimitsLogTargetBytes", wanted.target)
                        .detail(c"SpringBytes", room.buffer.spring)
                        .detail(c"TargetBytes", room.buffer.target)
                        .detail(c"TLLastReplyBytesInput", last.input)
                        .detail(c"TLSmoothDurableBytes", backlog.durable(now))
                        .detail(c"Queue", queue)
                        .detail(c"B", queue - room.buffer.target)
                        .detail(c"TargetRateRatio", own_strain)
                        .detail(c"WriteToReadLatencyLimit", readable_delay)
                        .detail(c"MinFreeSpace", room.reserve)
                        .detail(
                            c"LimitsMaxVersionDifference",
                            self.limits.version_difference,
                        )
                });
                (readable_delay, Reason::StorageReadableBehind)
            }
            false => (own_strain, own_reason),
        };
        let input_rate = backlog.input_rate(now);
        let limited = |share: f64, reason| Limitation {
            tps: basis * share,
            reason,
            culprit: id,
        };
        let current = (strain > 0.0)
            .then(|| {
                let Relief { share, .. } =
                    self.relief(backlog.durable_rate(now), input_rate, strain);
                let share = match strain < 0.75 {
                    true => greater(share, 0.95),
                    false => share,
                };
                limited(share, reason)
            })
            .map_or(current, |strained| current.lowered_to(strained));
        let share = room.buffer.write_rate(knobs.window()) / input_rate;
        let limitation = (input_rate > 0.0)
            .then(|| limited(share, Reason::LogWriteBandwidth))
            .filter(|limited| limited.tps < current.tps)
            .map_or(current, |limited| {
                self.journal.note(|| {
                    limited
                        .reason
                        .details()
                        .detail(c"TLogID", id.brief())
                        .detail(c"MinFreeSpace", room.reserve)
                        .detail(c"TLSmoothFreeSpace", backlog.available(now))
                        .detail(c"TLSmoothTotalSpace", backlog.capacity(now))
                        .detail(c"LimitsLogSpringBytes", wanted.spring)
                        .detail(c"LimitsLogTargetBytes", wanted.target)
                        .detail(c"SpringBytes", room.buffer.spring)
                        .detail(c"TargetBytes", room.buffer.target)
                        .detail(c"InputRate", input_rate)
                        .detail(c"X", share)
                        .detail(c"ActualTps", basis)
                        .detail(c"Lim", limited.tps)
                        .detail(c"LimitsTpsLimit", current.tps)
                });
                limited
            });
        LogVerdict {
            id,
            queue,
            spare: room.spare,
            limitation,
        }
    }

    fn warn_of_space(&self, id: Uid) {
        if self.now - self.last_warning.get() > WARNING_INTERVAL {
            self.last_warning.set(self.now);
            self.journal.warn(
                Event::new(Severity::Alarm, c"RkTlogMinFreeSpaceZero")
                    .detail(c"ReasonId", id.brief()),
            );
        }
    }

    fn relief(&self, durable_rate: f64, input_rate: f64, strain: f64) -> Relief {
        let smoothed = greater(durable_rate, self.basis / self.knobs.transactions_per_byte);
        Relief {
            smoothed,
            share: smoothed / (input_rate * strain),
        }
    }
}
