use std::collections::{BTreeMap, VecDeque};

use crustacean_runtime::event::{Event, Reporter};

use crate::{
    rate::{Journal, LimitKnobs, Limitation, Reason},
    recoveries::Recoveries,
    smoother::{greater, lesser},
    uid::Uid,
    world::{BlobRanges, Service},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum BlobThrottling {
    Disabled,
    Enabled,
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct BlobKnobs {
    pub usual_lag: f64,
    pub estimation_interval: f64,
    pub rising_ratio: f64,
    pub falling_ratio: f64,
    pub longest_block: f64,
    pub log_interval: f64,
    pub fetch_interval: f64,
    pub versions_per_second: i64,
    pub patience_end: f64,
    pub most_recoveries: f64,
    pub least_history: i32,
    pub throttling: BlobThrottling,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
#[repr(C)]
pub struct Released {
    pub total: i64,
    pub batch: i64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Release {
    released: Released,
    time: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Progress {
    time: f64,
    version: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Assignment {
    Flowing,
    Blocked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Patience {
    Endless,
    Limited,
}

#[derive(Clone, Copy, Debug)]
pub struct Exhausted;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Lateness {
    Harmless,
    Rising,
    Excessive,
    Hopeless,
}

impl Lateness {
    fn of(lag: f64, target: f64) -> Self {
        match lag {
            lag if lag > 3.0 * target => Self::Hopeless,
            lag if lag > target => Self::Excessive,
            lag if lag > target / 2.0 => Self::Rising,
            _ => Self::Harmless,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Evidence {
    Absent,
    Short {
        elapsed: f64,
        first: i64,
    },
    Partial {
        elapsed: f64,
        first: i64,
        start: Option<Release>,
        end: Option<Release>,
    },
    Measured {
        elapsed: f64,
        released: Released,
    },
}

#[derive(Clone, Copy, Debug)]
pub struct Demand<'a> {
    pub limits: &'a LimitKnobs,
    pub most_throughput: f64,
    pub patience: Patience,
    pub now: f64,
}

#[derive(Debug)]
pub struct BlobPace {
    knobs: BlobKnobs,
    releases: BTreeMap<i64, Release>,
    history: VecDeque<Progress>,
    caught_up: f64,
    unblocked: f64,
    latest_version: i64,
    ranges: BlobRanges,
    recoveries: Recoveries,
}

impl BlobPace {
    pub fn new(knobs: BlobKnobs, now: f64) -> Self {
        Self {
            knobs,
            releases: BTreeMap::new(),
            history: VecDeque::new(),
            caught_up: now,
            unblocked: now,
            latest_version: 0,
            ranges: BlobRanges::Absent,
            recoveries: Recoveries::new(Service::Accepting, now),
        }
    }

    pub fn start_in(&mut self, service: Service, now: f64) {
        self.recoveries = Recoveries::new(service, now);
    }

    pub fn turn_to(&mut self, service: Service, now: f64) {
        self.recoveries.turn_to(service, self.latest_version, now);
    }

    pub fn latest_version(&self) -> i64 {
        self.latest_version
    }

    pub fn learn_version(&mut self, version: i64) {
        self.latest_version = self.latest_version.max(version);
        self.recoveries.learn_version(self.latest_version);
    }

    pub fn learn_ranges(&mut self, ranges: BlobRanges) {
        self.ranges = ranges;
    }

    pub fn unblock(&mut self, now: f64) {
        self.unblocked = now;
    }

    pub fn assignment(&self, now: f64) -> Assignment {
        match now - self.unblocked < self.knobs.longest_block {
            true => Assignment::Flowing,
            false => Assignment::Blocked,
        }
    }

    pub fn advance(&mut self, version: i64, now: f64) {
        if version > 0 && self.assignment(now) == Assignment::Flowing {
            while self
                .history
                .back()
                .is_some_and(|last| version < last.version)
            {
                self.history.pop_back();
            }
            self.history.push_back(Progress { time: now, version });
        }
        while self.has_stale_history() {
            self.history.pop_front();
        }
    }

    pub fn release(&mut self, version: i64, released: Released, now: f64) {
        self.releases.insert(
            version,
            Release {
                released,
                time: now,
            },
        );
        while self.has_stale_release(now) {
            self.releases.pop_first();
        }
    }

    pub fn forget_old_recoveries(&mut self) {
        self.recoveries.keep_latest(self.knobs.most_recoveries);
    }

    pub fn rest(&mut self, now: f64) {
        self.caught_up = now;
        self.unblocked = now;
    }

    pub fn has_ranges(&self) -> bool {
        self.ranges == BlobRanges::Present
    }

    pub fn restrict(
        &mut self,
        current: Limitation,
        demand: Demand<'_>,
        journal: &Journal,
    ) -> Result<Limitation, Exhausted> {
        let Demand {
            limits,
            most_throughput,
            patience,
            now,
        } = demand;
        let version = self.history.back().map_or(0, |last| last.version);
        self.caught_up = self.caught_up_time(now);
        let lag = (now - self.caught_up) - self.recoveries.duration_since(version, now);
        let lateness = Lateness::of(lag, limits.blob_lag);
        let is_usual = limits.blob_lag == self.knobs.usual_lag;
        let is_exhausted = lateness == Lateness::Hopeless
            && patience == Patience::Limited
            && is_usual
            && now >= self.knobs.patience_end;
        let endured = |limitation| match is_exhausted {
            true => Err(Exhausted),
            false => Ok(limitation),
        };
        let recovery = self.recoveries.duration_since(version, now);
        let missing = Limitation {
            tps: 0.0,
            reason: Reason::BlobWorkerMissing,
            ..current
        };
        let lagging = |tps| Limitation {
            tps,
            reason: Reason::BlobWorkerLag,
            ..current
        };
        match (lateness, self.evidence()) {
            (Lateness::Harmless, _)
            | (
                Lateness::Rising,
                Evidence::Absent | Evidence::Short { .. } | Evidence::Partial { .. },
            )
            | (Lateness::Excessive, Evidence::Absent | Evidence::Short { .. }) => Ok(current),
            (Lateness::Hopeless, Evidence::Absent) => {
                journal.note(|| {
                    Reason::BlobWorkerMissing
                        .details()
                        .detail(c"BWLag", lag)
                        .detail(c"RecoveryDuration", recovery)
                        .detail(c"HistorySize", self.history.len())
                });
                endured(missing)
            }
            (Lateness::Hopeless, Evidence::Short { elapsed, first }) => {
                journal.note(|| {
                    Reason::BlobWorkerMissing
                        .details()
                        .detail(c"Elapsed", elapsed)
                        .detail(c"LastVer", version)
                        .detail(c"FirstVer", first)
                        .detail(c"BWLag", lag)
                        .detail(c"RecoveryDuration", recovery)
                });
                endured(missing)
            }
            (
                Lateness::Hopeless,
                Evidence::Partial {
                    first, start, end, ..
                },
            ) => {
                journal.note(|| {
                    let oldest = self.releases.keys().next().copied();
                    Reason::BlobWorkerMissing
                        .details()
                        .detail(c"LastValid", i64::from(end.is_some()))
                        .detail(c"FirstValid", i64::from(start.is_some()))
                        .detail(c"FirstVersion", oldest.unwrap_or(-1))
                        .detail(c"FirstBWVer", first)
                        .detail(c"LastBWVer", version)
                        .detail(c"VerTransactions", self.releases.len())
                        .detail(c"RecoveryDuration", recovery)
                });
                endured(missing)
            }
            (Lateness::Excessive, Evidence::Partial { elapsed, first, .. }) => {
                let covered = (version - first) as f64 / self.knobs.versions_per_second as f64;
                let progress = lesser(elapsed, covered);
                let limited = lagging(most_throughput * progress / elapsed);
                if limited.tps < current.tps {
                    journal.note(|| {
                        limited
                            .reason
                            .details()
                            .detail(c"BWLag", lag)
                            .detail(c"BWRate", limited.tps)
                            .detail(c"MaxTPS", most_throughput)
                            .detail(c"Progress", progress)
                            .detail(c"Elapsed", elapsed)
                    });
                }
                Ok(current.lowered_to(limited))
            }
            (lateness, Evidence::Measured { elapsed, released }) => {
                endured(current)?;
                let ratio = match lateness {
                    Lateness::Hopeless => 0.0,
                    Lateness::Excessive => self.knobs.falling_ratio,
                    Lateness::Rising | Lateness::Harmless => self.knobs.rising_ratio,
                };
                let total = released.total as f64;
                let limited = lagging(match is_usual {
                    true => ratio * total / elapsed,
                    false => {
                        let normal = (released.total - released.batch) as f64;
                        greater(0.0, ratio.mul_add(total, -normal) / elapsed)
                    }
                });
                if limited.tps < current.tps {
                    journal.note(|| {
                        limited
                            .reason
                            .details()
                            .detail(c"BWLag", lag)
                            .detail(c"BWRate", limited.tps)
                            .detail(c"Ratio", ratio)
                            .detail(c"Released", released.total)
                            .detail(c"Elapsed", elapsed)
                            .detail(c"LastVer", version)
                            .detail(c"RecoveryDuration", recovery)
                    });
                }
                Ok(current.lowered_to(limited))
            }
        }
    }

    pub fn progress_event(&self, version: i64, slowest: Uid, now: f64) -> Event {
        let blocked = match self.assignment(now) {
            Assignment::Flowing => 0_i64,
            Assignment::Blocked => 1,
        };
        Event::info(c"RkMinBlobWorkerVersion")
            .by(Reporter::Nobody)
            .detail(c"BWVersion", version)
            .detail(c"MaxVer", self.latest_version)
            .detail(c"MinId", slowest.brief())
            .detail(c"BMBlocked", blocked)
    }

    fn caught_up_time(&self, now: f64) -> f64 {
        self.history.back().map_or(self.caught_up, |last| {
            self.releases
                .range(last.version..)
                .next()
                .map(|(_, release)| release.time)
                .unwrap_or_else(|| {
                    let behind = (self.latest_version - last.version) as f64;
                    greater(
                        self.caught_up,
                        now - behind / self.knobs.versions_per_second as f64,
                    )
                })
        })
    }

    fn evidence(&self) -> Evidence {
        self.history.front().zip(self.history.back()).map_or(
            Evidence::Absent,
            |(Progress { time, version }, last)| {
                let (elapsed, first) = (last.time - time, *version);
                match elapsed > self.knobs.estimation_interval / 2.0 {
                    true => self.measure(elapsed, first, last.version),
                    false => Evidence::Short { elapsed, first },
                }
            },
        )
    }

    fn measure(&self, elapsed: f64, first: i64, last: i64) -> Evidence {
        let start = self.releases.range(..=first).next_back();
        let end = self.releases.range(last..).next();
        let (start, end) = (
            start.map(|(_, release)| *release),
            end.map(|(_, release)| *release),
        );
        start.zip(end).map_or(
            Evidence::Partial {
                elapsed,
                first,
                start,
                end,
            },
            |(start, end)| Evidence::Measured {
                elapsed,
                released: Released {
                    total: end.released.total - start.released.total,
                    batch: end.released.batch - start.released.batch,
                },
            },
        )
    }

    fn has_stale_history(&self) -> bool {
        self.history.len() as i64 > i64::from(self.knobs.least_history)
            && self
                .history
                .get(1)
                .zip(self.history.back())
                .is_some_and(|(second, last)| {
                    second.time < last.time - self.knobs.estimation_interval
                })
    }

    fn has_stale_release(&self, now: f64) -> bool {
        self.releases
            .iter()
            .nth(1)
            .is_some_and(|(version, second)| {
                second.time < now - (2.0 * self.knobs.usual_lag)
                    && self
                        .history
                        .front()
                        .is_none_or(|first| *version < first.version)
            })
    }
}
