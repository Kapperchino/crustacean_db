use std::{
    cell::Cell,
    collections::{BTreeMap, VecDeque},
};

use bytes::Bytes;
use crustacean_runtime::event::{Event, Severity};

use crate::{
    blob::{BlobKnobs, BlobPace, BlobThrottling, Demand, Exhausted, Patience, Released},
    configuration::{BlobGranules, Configuration},
    health::{Health, StorageHealth, WorstHealth},
    rate::{
        Exemption, Figures, History, Journal, LagLimit, LimitKnobs, Limitation, LogVerdict,
        RateKnobs, Reason, Scene, StorageVerdict, Straggler, Supply, select_lag, select_storage,
    },
    smoother::{Smoother, greater},
    tracker::{LogTracker, Standing, StorageTracker},
    uid::Uid,
    world::{Admission, BatchSupply, CostReport, Locality, LogReport, Pace, StorageReport},
};

const PROXY_TIMEOUT: f64 = 1.0;
const SPED_UP_RATE: f64 = 100.0;

#[derive(Clone, Copy, Debug, Default)]
pub struct Proxy {
    pub released: Released,
    pub version: i64,
    pub throttling_revision: u64,
    pub throttling_time: f64,
    pub time: f64,
}

#[derive(Debug, Default)]
struct Limits {
    lag: LagLimit,
    tps: f64,
}

#[derive(Clone, Copy, Debug)]
struct Lags {
    worst: i64,
    limiting: i64,
    readable_delay: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct Circumstances {
    pub supply: Supply,
    pub pace: Pace,
    pub patience: Patience,
    pub now: f64,
}

#[derive(Debug)]
pub struct Keeper {
    pub configuration: Configuration,
    pub remote: Option<Bytes>,
    pub health: Health,
    pub blob: BlobPace,
    pub last_listing: f64,
    pub batch_supply: BatchSupply,
    pub storage: BTreeMap<Uid, StorageTracker>,
    knobs: RateKnobs,
    blob_throttling: BlobThrottling,
    logs: BTreeMap<Uid, LogTracker>,
    proxies: BTreeMap<Uid, Proxy>,
    released: Smoother,
    batch_released: Smoother,
    durable: Smoother,
    history: VecDeque<f64>,
    normal: Limits,
    batch: Limits,
    last_warning: f64,
}

impl Keeper {
    pub fn new(knobs: RateKnobs, blob: BlobKnobs, now: f64) -> Self {
        let usual = Smoother::new(knobs.folding.usual);
        Self {
            configuration: Configuration::default(),
            remote: None,
            health: Health::default(),
            blob: BlobPace::new(blob, now),
            last_listing: now,
            batch_supply: BatchSupply::Ample,
            storage: BTreeMap::new(),
            knobs,
            blob_throttling: blob.throttling,
            logs: BTreeMap::new(),
            proxies: BTreeMap::new(),
            released: usual.clone(),
            batch_released: usual,
            durable: Smoother::new(knobs.folding.slow),
            history: VecDeque::new(),
            normal: Limits::default(),
            batch: Limits::default(),
            last_warning: 0.0,
        }
    }

    pub fn track_storage(&mut self, id: Uid, locality: Locality) {
        self.storage
            .insert(id, StorageTracker::new(locality, self.knobs.folding));
        self.health.storage.insert(id, StorageHealth::default());
    }

    pub fn forget_storage(&mut self, id: Uid) {
        self.storage.remove(&id);
        self.health.storage.remove(&id);
    }

    pub fn track_log(&mut self, id: Uid) {
        self.logs.insert(id, LogTracker::new(self.knobs.folding));
    }

    pub fn forget_log(&mut self, id: Uid) {
        self.logs.remove(&id);
    }

    pub fn hear_storage(&mut self, id: Uid, report: StorageReport, admission: Admission, now: f64) {
        let (disk_usage, processor_usage) = (report.disk_usage, report.processor_usage);
        let storage = self.storage.get_mut(&id).expect("the server is tracked");
        let growth = storage.absorb(report, admission, now);
        let health = StorageHealth {
            queue: storage.backlog.queue(now),
            durability_lag: storage.durability_lag(now),
            disk_usage,
            processor_usage,
        };
        self.health.storage.insert(id, health);
        self.count_durable(growth, now);
    }

    pub fn hear_log(&mut self, id: Uid, report: LogReport, now: f64) {
        let log = self.logs.get_mut(&id).expect("the log is tracked");
        let growth = log.absorb(report, now);
        self.count_durable(growth, now);
    }

    pub fn miss_storage(&mut self, id: Uid) -> Standing {
        let storage = self.storage.get_mut(&id).expect("the server is tracked");
        std::mem::replace(&mut storage.standing, Standing::Silent)
    }

    pub fn miss_log(&mut self, id: Uid) -> Standing {
        let log = self.logs.get_mut(&id).expect("the log is tracked");
        std::mem::replace(&mut log.standing, Standing::Silent)
    }

    pub fn add_costs(&mut self, report: &CostReport) {
        report.costs.iter().for_each(|cost| {
            self.storage
                .get_mut(&cost.server)
                .into_iter()
                .for_each(|storage| storage.add_cost(&cost.tag, cost.cost));
        });
    }

    pub fn limited_storage(&self) -> impl Iterator<Item = (Uid, &StorageTracker)> {
        self.nearby_storage()
            .filter(|(_, storage)| storage.admission == Admission::Open)
    }

    pub fn proxy_count(&self) -> usize {
        self.proxies.len()
    }

    pub fn proxy_mut(&mut self, id: Uid) -> &mut Proxy {
        self.proxies.entry(id).or_default()
    }

    pub fn count_released(&mut self, id: Uid, released: Released, version: i64, now: f64) -> Proxy {
        let proxy = self.proxies.entry(id).or_default();
        let previous = *proxy;
        *proxy = Proxy {
            released,
            version,
            time: now,
            ..previous
        };
        [
            (&mut self.released, previous.released.total, released.total),
            (
                &mut self.batch_released,
                previous.released.batch,
                released.batch,
            ),
        ]
        .into_iter()
        .filter(|(_, previous, _)| *previous > 0)
        .for_each(|(smoother, previous, total)| smoother.add((total - previous) as f64, now));
        self.blob.learn_version(version);
        previous
    }

    pub fn tps(&self, supply: Supply) -> f64 {
        match supply {
            Supply::Normal => self.normal.tps,
            Supply::Batch => self.batch.tps,
        }
    }

    pub fn review_batch_supply(&mut self, limited_ratio: f64, now: f64) {
        self.batch_supply = match self.released.rate(now) > limited_ratio * self.batch.tps {
            true => BatchSupply::Limited,
            false => BatchSupply::Ample,
        };
    }

    pub fn throughput(&self, now: f64) -> f64 {
        self.released.rate(now)
    }

    pub fn batch_throughput(&self, now: f64) -> f64 {
        self.batch_released.rate(now)
    }

    pub fn sample(&mut self, now: f64) {
        let basis = self.basis(now);
        if self.history.len() as i64 > i64::from(self.knobs.most_samples) {
            self.history.pop_front();
        }
        self.history.push_back(basis);
        if self.is_blob_limited() {
            let (version, released) = self.proxies.values().fold(
                (0, Released::default()),
                |(version, released), proxy| {
                    (
                        version.max(proxy.version),
                        Released {
                            total: released.total + proxy.released.total,
                            batch: released.batch + proxy.released.batch,
                        },
                    )
                },
            );
            self.blob.release(version, released, now);
        }
        self.blob.forget_old_recoveries();
    }

    pub fn forget_silent_proxies(&mut self, now: f64) {
        self.proxies
            .retain(|_, proxy| proxy.time >= now - PROXY_TIMEOUT);
    }

    pub fn update(
        &mut self,
        circumstances: Circumstances,
        journal: &Journal,
    ) -> Result<Update, Exhausted> {
        let Circumstances {
            supply,
            pace,
            patience,
            now,
        } = circumstances;
        let knobs = self.knobs;
        let limits = match supply {
            Supply::Normal => knobs.normal,
            Supply::Batch => knobs.batch,
        };
        let basis = self.basis(now);
        let scene = Scene {
            knobs: &knobs,
            limits: &limits,
            journal,
            basis,
            now,
            last_warning: Cell::new(self.last_warning),
        };
        let most_spared = self.configuration.spared_machines(knobs.spared_machines);
        let mut exemption = Exemption::new(most_spared);
        let verdicts: Vec<StorageVerdict<'_>> = self
            .limited_storage()
            .map(|(id, storage)| scene.judge_storage(id, storage))
            .collect();
        let storage_servers = verdicts.len() as i32;
        let worst_free_space_storage = verdicts
            .iter()
            .fold(i64::MAX, |worst, verdict| worst.min(verdict.spare));
        let worst_storage_queue = verdicts
            .iter()
            .fold(0, |worst, verdict| worst.max(verdict.queue));
        let worst_durability_lag = verdicts
            .iter()
            .fold(0, |worst, verdict| worst.max(verdict.lag));
        let selected = select_storage(&verdicts, &mut exemption);
        let straggler = select_lag(&verdicts, most_spared);
        let limiting_durability_lag = straggler.map_or(0, |straggler| straggler.lag);
        let limitation =
            self.restrict_by_lag(selected.limitation, straggler, supply, &limits, journal);
        let limitation = self.restrict_by_blobs(limitation, &limits, patience, journal, now)?;
        let lags = self.version_lags(&exemption, limits.version_difference);
        let logs: Vec<LogVerdict> = self
            .logs
            .iter()
            .filter(|(_, log)| log.standing == Standing::Responding)
            .scan(limitation, |current, (id, log)| {
                let verdict = scene.judge_log(*id, log, lags.readable_delay, *current);
                *current = verdict.limitation;
                Some(verdict)
            })
            .collect();
        self.last_warning = scene.last_warning.get();
        self.health
            .log_queues
            .extend(logs.iter().map(|log| (log.id, log.queue)));
        let worst_log_queue = logs.iter().fold(0, |worst, log| worst.max(log.queue));
        let worst_free_space_log = logs
            .iter()
            .fold(i64::MAX, |worst, log| worst.min(log.spare));
        let limitation = logs
            .last()
            .map_or(limitation, |log| log.limitation)
            .at_least(0.0);
        let limitation = match pace {
            Pace::Ordinary => limitation,
            Pace::SpedUp => limitation.at_least(SPED_UP_RATE),
        };
        self.health.worst = WorstHealth {
            storage_queue: worst_storage_queue,
            limiting_storage_queue: selected.queue,
            durability_lag: worst_durability_lag,
            limiting_durability_lag,
            log_queue: worst_log_queue,
        };
        let listing = match now - self.last_listing > knobs.list_timeout {
            true => Listing::Overdue,
            false => Listing::Recent,
        };
        let limitation = match listing {
            Listing::Overdue => {
                journal
                    .warn(Event::new(Severity::Alarm, c"RkSSListFetchTimeout").once_per_second());
                Limitation {
                    tps: 0.0,
                    reason: Reason::StorageListFetchFailed,
                    culprit: Uid::NONE,
                }
            }
            Listing::Recent if limitation.tps == f64::INFINITY => Limitation {
                tps: knobs.default_rate,
                ..limitation
            },
            Listing::Recent => limitation,
        };
        let bounded = limitation
            .at_least(limits.least_rate)
            .at_most(limits.most_rate);
        self.limits_mut(supply).tps = bounded.tps;
        Ok(Update {
            unbounded: limitation.tps,
            figures: Figures {
                tps_limit: bounded.tps,
                released_tps: self.released.rate(now),
                tps_basis: basis,
                culprit: bounded.culprit,
                grv_proxies: self.proxies.len() as u64,
                worst_free_space_storage,
                worst_free_space_log,
                worst_storage_queue,
                limiting_storage_queue: selected.queue,
                worst_log_queue,
                disk_usage: self.disk_usage(),
                worst_version_lag: lags.worst,
                limiting_version_lag: lags.limiting,
                worst_durability_lag,
                limiting_durability_lag,
                reason: bounded.reason,
                storage_servers,
                logs: logs.len() as i32,
                supply,
            },
        })
    }

    fn basis(&self, now: f64) -> f64 {
        greater(
            greater(1.0, self.released.rate(now)),
            self.durable.rate(now) / self.knobs.transaction_size,
        )
    }

    fn count_durable(&mut self, growth: Option<f64>, now: f64) {
        growth
            .into_iter()
            .for_each(|growth| self.durable.add(growth, now));
    }

    fn nearby_storage(&self) -> impl Iterator<Item = (Uid, &StorageTracker)> {
        self.storage
            .iter()
            .filter(|(_, storage)| {
                storage.standing == Standing::Responding
                    && (self.remote.is_none() || storage.locality.datacenter != self.remote)
            })
            .map(|(id, storage)| (*id, storage))
    }

    fn limits_mut(&mut self, supply: Supply) -> &mut Limits {
        match supply {
            Supply::Normal => &mut self.normal,
            Supply::Batch => &mut self.batch,
        }
    }

    fn is_blob_limited(&self) -> bool {
        self.configuration.blob_granules == BlobGranules::Enabled
            && self.blob_throttling == BlobThrottling::Enabled
    }

    fn most_throughput(&self) -> f64 {
        self.history.iter().copied().fold(0.0, greater)
    }

    fn restrict_by_lag(
        &mut self,
        current: Limitation,
        straggler: Option<Straggler>,
        supply: Supply,
        limits: &LimitKnobs,
        journal: &Journal,
    ) -> Limitation {
        let knobs = self.knobs;
        let is_sampled = self.history.len() as i64 > i64::from(knobs.least_samples);
        let history = match is_sampled {
            true => History::Sufficient {
                most: self.most_throughput(),
            },
            false => History::Short,
        };
        let target = limits.durability_lag + knobs.readable_versions;
        straggler.map_or(current, |Straggler { id, lag }| {
            let limit = &mut self.limits_mut(supply).lag;
            let last_lag = limit.last_lag();
            limit
                .adapt(lag, history, target, &knobs)
                .filter(|tps| *tps < current.tps)
                .map_or(current, |tps| {
                    let reason = Reason::StorageDurabilityLag;
                    journal.note(|| {
                        reason
                            .details_after(c"SSID", id)
                            .detail(c"LimitsDurabilityLagLimit", tps)
                            .detail(c"LimitsTpsLimit", current.tps)
                            .detail(c"LimitingDurabilityLag", lag)
                            .detail(c"LimitsLastDurabilityLag", last_lag)
                    });
                    Limitation {
                        tps,
                        reason,
                        ..current
                    }
                })
        })
    }

    fn restrict_by_blobs(
        &mut self,
        current: Limitation,
        limits: &LimitKnobs,
        patience: Patience,
        journal: &Journal,
        now: f64,
    ) -> Result<Limitation, Exhausted> {
        let demand = Demand {
            limits,
            most_throughput: self.most_throughput(),
            patience,
            now,
        };
        match self.is_blob_limited() && self.blob.has_ranges() {
            true => self.blob.restrict(current, demand, journal),
            false => {
                self.blob.rest(now);
                Ok(current)
            }
        }
    }

    fn version_lags(&self, exemption: &Exemption, difference: f64) -> Lags {
        let (oldest, oldest_limiting) =
            self.nearby_storage()
                .fold((i64::MAX, i64::MAX), |(oldest, limiting), (_, storage)| {
                    let limiting = match exemption.includes(&storage.locality) {
                        true => limiting,
                        false => limiting.min(storage.version),
                    };
                    (oldest.min(storage.version), limiting)
                });
        let newest = self
            .logs
            .values()
            .filter(|log| log.standing == Standing::Responding)
            .map(|log| log.version)
            .fold(i64::MIN, i64::max);
        match (oldest, newest) {
            (i64::MAX, _) | (_, i64::MIN) => Lags {
                worst: 0,
                limiting: 0,
                readable_delay: 0.0,
            },
            (oldest, newest) => {
                let behind = newest.wrapping_sub(oldest_limiting);
                Lags {
                    worst: (newest - oldest).max(0),
                    limiting: behind.max(0),
                    readable_delay: (behind as f64 - difference / 2.0) / (difference / 4.0),
                }
            }
        }
    }

    fn disk_usage(&self) -> i64 {
        let logs = self.logs.values().map(|log| (log.standing, &log.backlog));
        let storage = self
            .storage
            .values()
            .map(|storage| (storage.standing, &storage.backlog));
        logs.chain(storage)
            .filter(|(standing, _)| *standing == Standing::Responding)
            .map(|(_, backlog)| backlog.last().space.used)
            .sum()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Listing {
    Recent,
    Overdue,
}

#[derive(Debug)]
pub struct Update {
    pub unbounded: f64,
    pub figures: Figures,
}
