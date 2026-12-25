use std::{borrow::Cow, collections::BTreeSet, ffi::CStr};

use bytes::Bytes;
use crustacean_ratekeeper::{
    backlog::{Buffer, DiskSpace, Folding, QueueReport},
    blob::{BlobKnobs, BlobPace, BlobThrottling, Demand, Exhausted, Patience, Released},
    configuration::BlobGranules,
    keeper::{Circumstances, Keeper, Update},
    rate::{Explanations, Journal, LimitKnobs, Limitation, RateKnobs, Reason, Step, Supply},
    uid::Uid,
    world::{
        Admission, BatchSupply, BlobRanges, Locality, LogReport, Pace, Service, StorageReport,
    },
};
use crustacean_runtime::event::Reporter;

const DIGEST: u64 = 13_102_223_130_442_907_469;
const REASONS: [u32; 14] = [
    6452, 2019, 1090, 49702, 17241, 6057, 487, 21511, 52380, 6342, 242, 59318, 7438, 1173,
];
const EXHAUSTED: u32 = 46;
const WARNINGS: u32 = 8130;

const EXPLANATIONS: [&[&CStr]; 9] = [
    &[
        c"Reason",
        c"SSID",
        c"SSSmoothTotalSpace",
        c"SSSmoothFreeSpace",
        c"TargetBytes",
        c"LimitsStorageTargetBytes",
        c"MinFreeSpace",
    ],
    &[
        c"Reason",
        c"FromReason",
        c"SSID",
        c"SSSmoothTotalSpace",
        c"LimitsStorageTargetBytes",
        c"LimitsStorageSpringBytes",
        c"SSSmoothFreeSpace",
        c"MinFreeSpace",
        c"SSLastReplyBytesInput",
        c"SSSmoothDurableBytes",
        c"StorageQueue",
        c"TargetBytes",
        c"SpringBytes",
        c"SSVerySmoothDurableBytesRate",
        c"SmoothedRate",
        c"X",
        c"ActualTps",
        c"Lim",
        c"LimitTps",
        c"InputRate",
        c"TargetRateRatio",
    ],
    &[
        c"SSID",
        c"Reason",
        c"LimitsDurabilityLagLimit",
        c"LimitsTpsLimit",
        c"LimitingDurabilityLag",
        c"LimitsLastDurabilityLag",
    ],
    &[
        c"Reason",
        c"BWLag",
        c"BWRate",
        c"Ratio",
        c"Released",
        c"Elapsed",
        c"LastVer",
        c"RecoveryDuration",
    ],
    &[
        c"Reason",
        c"LastValid",
        c"FirstValid",
        c"FirstVersion",
        c"FirstBWVer",
        c"LastBWVer",
        c"VerTransactions",
        c"RecoveryDuration",
    ],
    &[
        c"Reason",
        c"BWLag",
        c"BWRate",
        c"MaxTPS",
        c"Progress",
        c"Elapsed",
    ],
    &[
        c"TLogID",
        c"Reason",
        c"TLSmoothFreeSpace",
        c"TLSmoothTotalSpace",
        c"LimitsLogTargetBytes",
        c"TargetBytes",
        c"MinFreeSpace",
    ],
    &[
        c"TLogID",
        c"Reason",
        c"TLSmoothFreeSpace",
        c"TLSmoothTotalSpace",
        c"LimitsLogSpringBytes",
        c"LimitsLogTargetBytes",
        c"SpringBytes",
        c"TargetBytes",
        c"TLLastReplyBytesInput",
        c"TLSmoothDurableBytes",
        c"Queue",
        c"B",
        c"TargetRateRatio",
        c"WriteToReadLatencyLimit",
        c"MinFreeSpace",
        c"LimitsMaxVersionDifference",
    ],
    &[
        c"Reason",
        c"TLogID",
        c"MinFreeSpace",
        c"TLSmoothFreeSpace",
        c"TLSmoothTotalSpace",
        c"LimitsLogSpringBytes",
        c"LimitsLogTargetBytes",
        c"SpringBytes",
        c"TargetBytes",
        c"InputRate",
        c"X",
        c"ActualTps",
        c"Lim",
        c"LimitsTpsLimit",
    ],
];
const EARLY_EXPLANATIONS: [&[&CStr]; 2] = [
    &[c"Reason", c"BWLag", c"RecoveryDuration", c"HistorySize"],
    &[
        c"Reason",
        c"Elapsed",
        c"LastVer",
        c"FirstVer",
        c"BWLag",
        c"RecoveryDuration",
    ],
];

struct Rolls(u32);

impl Rolls {
    fn next(&mut self) -> i64 {
        self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        i64::from(self.0 >> 16)
    }

    fn below(&mut self, end: i64) -> i64 {
        self.next() % end
    }

    fn one_in(&mut self, count: i64) -> bool {
        self.below(count) == 0
    }
}

#[derive(Default)]
struct Tally {
    digest: u64,
    reasons: [u32; 14],
    warnings: u32,
    explanations: BTreeSet<Vec<Cow<'static, CStr>>>,
}

impl Tally {
    fn bits(&mut self, bits: u64) {
        self.digest = (self.digest ^ bits).wrapping_mul(0x0100_0000_01b3);
    }

    fn real(&mut self, value: f64) {
        self.bits(value.to_bits());
    }

    fn whole(&mut self, value: i64) {
        self.bits(value as u64);
    }

    fn steps(&mut self, steps: Vec<Step>) {
        steps.into_iter().for_each(|step| match step {
            Step::Event(event) if event.kind == c"RatekeeperLimitReasonDetails" => {
                assert_eq!(event.reporter, Reporter::Nobody);
                let names = event.details.into_iter().map(|detail| detail.name);
                self.explanations.insert(names.collect());
            }
            Step::Event(event) if event.kind == c"RkTlogMinFreeSpaceZero" => self.warnings += 1,
            Step::Event(_) | Step::Observation(_) => {}
        });
    }

    fn update(&mut self, update: &Update, batch_throughput: f64) {
        let figures = &update.figures;
        self.reasons[figures.reason as usize] += 1;
        self.real(figures.tps_limit);
        self.whole(figures.reason as i64);
        [figures.released_tps, batch_throughput, figures.tps_basis]
            .into_iter()
            .for_each(|rate| self.real(rate));
        [
            i64::from(figures.storage_servers),
            figures.grv_proxies as i64,
            i64::from(figures.logs),
            figures.worst_free_space_storage,
            figures.worst_free_space_log,
            figures.worst_storage_queue,
            figures.limiting_storage_queue,
            figures.worst_log_queue,
            figures.disk_usage,
            figures.worst_version_lag,
            figures.limiting_version_lag,
            figures.worst_durability_lag,
            figures.limiting_durability_lag,
            1,
            2,
            3,
            4,
            1,
        ]
        .into_iter()
        .for_each(|figure| self.whole(figure));
    }
}

#[derive(Clone, Default)]
struct Source {
    instance: i64,
    durable: i64,
    spread: i64,
    room: i64,
}

impl Source {
    fn measure(&mut self, rolls: &mut Rolls) -> QueueReport {
        if rolls.one_in(64) {
            self.instance += 1;
            self.durable = 0;
        }
        if rolls.one_in(16) {
            self.spread = match rolls.one_in(3) {
                true => 40_000,
                false => 3_000,
            };
        }
        if rolls.one_in(16) {
            self.room = match rolls.one_in(4) {
                true => 3_000,
                false => 5_000_000,
            };
        }
        self.durable += rolls.next() * 1_000;
        let input = self.durable + rolls.next() * self.spread;
        let free = rolls.next() * self.room;
        QueueReport {
            instance: self.instance,
            durable: self.durable,
            input,
            space: DiskSpace {
                free,
                total: rolls.next() * 200_000,
                used: rolls.next() * 10,
                available: free + rolls.next(),
            },
        }
    }
}

fn limits(storage: i64, log: Buffer, difference: f64, lag: i64, blob_lag: f64) -> LimitKnobs {
    LimitKnobs {
        storage: Buffer {
            target: storage,
            spring: 100_000_000,
        },
        log,
        version_difference: difference,
        durability_lag: lag,
        blob_lag,
        least_rate: 0.0,
        most_rate: 1e9,
    }
}

fn rate_knobs(spared_machines: i32, batch_blob_lag: f64) -> RateKnobs {
    let (log, batch_log) = (
        Buffer {
            target: 2_400_000_000,
            spring: 400_000_000,
        },
        Buffer {
            target: 1_400_000_000,
            spring: 300_000_000,
        },
    );
    RateKnobs {
        normal: limits(1_000_000_000, log, 1e6, 350_000_000, 10.0),
        batch: LimitKnobs {
            least_rate: 3.0,
            most_rate: 2e5,
            ..limits(750_000_000, batch_log, 7e5, 250_000_000, batch_blob_lag)
        },
        folding: Folding {
            usual: 1.0,
            slow: 10.0,
        },
        transaction_size: 1e7,
        transactions_per_byte: 1000.0,
        least_space: 100_000_000,
        least_space_ratio: 0.05,
        readable_versions: 5_000_000,
        versions_per_second: 1_000_000,
        initial_lag_multiplier: 1.02,
        lag_reduction: 0.9999,
        lag_increase: 1.001,
        lag_leeway: 50_000_000,
        default_rate: 1e6,
        list_timeout: 20.0,
        explanation_odds: 0.1,
        spared_machines,
        least_samples: 20,
        most_samples: 60,
        explanations: Explanations::Omitted,
    }
}

fn blob_knobs(patience_end: f64) -> BlobKnobs {
    BlobKnobs {
        usual_lag: 10.0,
        estimation_interval: 10.0,
        rising_ratio: 1.1,
        falling_ratio: 0.9,
        longest_block: 10.0,
        log_interval: 1.0,
        fetch_interval: 1.0,
        versions_per_second: 1_000_000,
        patience_end,
        most_recoveries: 4.0,
        least_history: 10,
        throttling: BlobThrottling::Enabled,
    }
}

struct Episode<'a> {
    rolls: &'a mut Rolls,
    tally: &'a mut Tally,
    keeper: Keeper,
    now: f64,
    pace: Pace,
    storage: Vec<Source>,
    logs: Vec<Source>,
    released: [Released; 2],
    blob_version: i64,
    durability_lag: i64,
    has_slow_workers: Toggle,
    listing: Toggle,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Toggle {
    Off,
    On,
}

impl Toggle {
    fn flipped(self) -> Self {
        match self {
            Self::Off => Self::On,
            Self::On => Self::Off,
        }
    }
}

fn storage_id(place: usize) -> Uid {
    Uid([place as u64 + 1; 2])
}

fn log_id(place: usize) -> Uid {
    Uid([place as u64 + 100, 0])
}

impl<'a> Episode<'a> {
    fn new(rolls: &'a mut Rolls, tally: &'a mut Tally) -> Self {
        let now = 1000.0 + rolls.below(1000) as f64;
        let spared_machines = rolls.below(3) as i32;
        let batch_blob_lag = match rolls.one_in(8) {
            true => 10.0,
            false => 6.0,
        };
        let patience_end = now
            + match rolls.one_in(4) {
                true => 100.0,
                false => 1e9,
            };
        let mut keeper = Keeper::new(
            rate_knobs(spared_machines, batch_blob_lag),
            blob_knobs(patience_end),
            now,
        );
        let service = match rolls.one_in(2) {
            true => Service::Recovering,
            false => Service::Accepting,
        };
        keeper.blob.start_in(service, now);
        keeper.remote = rolls.one_in(2).then(|| Bytes::from_static(b"d1"));
        let storage = 1 + rolls.below(6) as usize;
        let logs = 1 + rolls.below(3) as usize;
        (0..storage).for_each(|place| {
            let zone = (!rolls.one_in(8)).then(|| Bytes::from(format!("z{}", rolls.below(4))));
            let datacenter = Some(Bytes::from(format!("d{}", rolls.below(2))));
            keeper.track_storage(storage_id(place), Locality { zone, datacenter });
        });
        (0..logs).for_each(|place| keeper.track_log(log_id(place)));
        Self {
            rolls,
            tally,
            keeper,
            now,
            pace: Pace::Ordinary,
            storage: vec![Source::default(); storage],
            logs: vec![Source::default(); logs],
            released: [Released::default(); 2],
            blob_version: 1,
            durability_lag: 0,
            has_slow_workers: Toggle::Off,
            listing: Toggle::On,
        }
    }

    fn step(&mut self) -> Result<(), Exhausted> {
        self.now += self.rolls.below(150) as f64 / 100.0;
        let latest = (self.now * 1e6) as i64;
        self.reconfigure();
        self.report_storage(latest);
        self.report_logs(latest);
        self.release(latest);
        self.advance_blobs(latest);
        if self.rolls.one_in(60) {
            let service = match self.rolls.one_in(2) {
                true => Service::Recovering,
                false => Service::Accepting,
            };
            self.keeper.blob.turn_to(service, self.now);
        }
        if self.rolls.one_in(200) {
            self.pace = Pace::SpedUp;
        }
        self.tick()
    }

    fn reconfigure(&mut self) {
        if self.rolls.one_in(32) {
            self.keeper.configuration.storage_team_size = self.rolls.below(4) as i32;
        }
        if self.rolls.one_in(32) {
            self.keeper.configuration.blob_granules = match self.rolls.one_in(3) {
                true => BlobGranules::Disabled,
                false => BlobGranules::Enabled,
            };
        }
        if self.rolls.one_in(32) {
            self.keeper.blob.learn_ranges(match self.rolls.one_in(4) {
                true => BlobRanges::Absent,
                false => BlobRanges::Present,
            });
        }
        if self.rolls.one_in(60) {
            self.listing = self.listing.flipped();
        }
        if self.listing == Toggle::On {
            self.keeper.last_listing = self.now;
        }
        if self.rolls.one_in(40) {
            self.durability_lag = self.rolls.next() * 8000;
        }
    }

    fn report_storage(&mut self, latest: i64) {
        (0..self.storage.len()).for_each(|place| {
            let id = storage_id(place);
            match self.rolls.one_in(12) {
                true => {
                    self.keeper.miss_storage(id);
                }
                false => {
                    let queue = self.storage[place].measure(self.rolls);
                    let version = latest - self.rolls.next() * 40;
                    let durable_version = version - self.durability_lag - self.rolls.next();
                    let report = StorageReport {
                        queue,
                        version,
                        durable_version,
                        processor_usage: 0.0,
                        disk_usage: 0.0,
                        busiest: Vec::new(),
                    };
                    let admission = match self.rolls.one_in(20) {
                        true => Admission::Closed,
                        false => Admission::Open,
                    };
                    self.keeper.hear_storage(id, report, admission, self.now);
                    let health = self.keeper.health.storage[&id];
                    self.tally.whole(health.queue);
                    self.tally.whole(health.durability_lag);
                }
            }
        });
    }

    fn report_logs(&mut self, latest: i64) {
        (0..self.logs.len()).for_each(|place| {
            let id = log_id(place);
            match self.rolls.one_in(12) {
                true => {
                    self.keeper.miss_log(id);
                }
                false => {
                    let queue = self.logs[place].measure(self.rolls);
                    let version = latest - self.rolls.next();
                    self.keeper
                        .hear_log(id, LogReport { queue, version }, self.now);
                }
            }
        });
    }

    fn release(&mut self, latest: i64) {
        (0..2).for_each(|place| {
            if !self.rolls.one_in(5) {
                let released = &mut self.released[place];
                released.total += self.rolls.below(5000);
                released.batch += self.rolls.below(1000);
                let version = latest - self.rolls.next();
                let id = Uid([place as u64 + 50, 0]);
                self.keeper.count_released(id, *released, version, self.now);
            }
        });
    }

    fn advance_blobs(&mut self, latest: i64) {
        if self.rolls.one_in(80) {
            self.has_slow_workers = self.has_slow_workers.flipped();
        }
        if !self.rolls.one_in(6) {
            self.blob_version += match self.has_slow_workers {
                Toggle::On => self.rolls.next() * 4,
                Toggle::Off => (latest - self.blob_version) / 2,
            };
            if self.rolls.one_in(5) {
                self.keeper.blob.unblock(self.now);
            }
            let version = match self.rolls.one_in(30) {
                true => 0,
                false => self.blob_version - self.rolls.below(7),
            };
            self.keeper.blob.advance(version, self.now);
        }
    }

    fn tick(&mut self) -> Result<(), Exhausted> {
        self.keeper.sample(self.now);
        [Supply::Normal, Supply::Batch]
            .into_iter()
            .try_for_each(|supply| {
                let circumstances = Circumstances {
                    supply,
                    pace: self.pace,
                    patience: Patience::Limited,
                    now: self.now,
                };
                let journal = Journal::new(Explanations::Sampled);
                let update = self.keeper.update(circumstances, &journal)?;
                self.tally.steps(journal.into_steps());
                self.tally
                    .update(&update, self.keeper.batch_throughput(self.now));
                Ok(())
            })?;
        self.keeper.review_batch_supply(2.0, self.now);
        self.keeper.forget_silent_proxies(self.now);
        let worst = self.keeper.health.worst;
        self.tally.whole(match self.keeper.batch_supply {
            BatchSupply::Ample => 0,
            BatchSupply::Limited => 1,
        });
        self.tally.whole(self.keeper.proxy_count() as i64);
        self.tally.whole(worst.log_queue);
        self.tally.whole(worst.limiting_storage_queue);
        Ok(())
    }
}

#[test]
fn limits_have_the_bits_of_the_cpp_ratekeeper() {
    let mut rolls = Rolls(7);
    let mut tally = Tally::default();
    let exhausted = (0..400)
        .filter(|_| {
            let mut episode = Episode::new(&mut rolls, &mut tally);
            (0..300).try_for_each(|_| episode.step()).is_err()
        })
        .count();
    assert_eq!(tally.reasons, REASONS);
    assert_eq!((exhausted as u32, tally.warnings), (EXHAUSTED, WARNINGS));
    assert_eq!(tally.digest, DIGEST);
    assert_eq!(
        tally.explanations,
        EXPLANATIONS
            .iter()
            .map(|names| names.iter().map(|name| Cow::Borrowed(*name)).collect())
            .collect()
    );
}

#[test]
fn blob_workers_without_enough_history_stop_transactions() {
    let limits = rate_knobs(1, 10.0).batch;
    let mut pace = BlobPace::new(blob_knobs(f64::INFINITY), 0.0);
    let mut explained = |version| {
        pace.learn_version(1_000_000_000);
        pace.unblock(40.0);
        pace.advance(version, 40.0);
        let demand = Demand {
            limits: &limits,
            most_throughput: 100.0,
            patience: Patience::Endless,
            now: 40.0,
        };
        let journal = Journal::new(Explanations::Sampled);
        let limitation = pace
            .restrict(Limitation::NONE, demand, &journal)
            .expect("patience is endless");
        assert_eq!(limitation.tps, 0.0);
        assert_eq!(limitation.reason, Reason::BlobWorkerMissing);
        journal
            .into_steps()
            .into_iter()
            .flat_map(|step| match step {
                Step::Event(event) => event.details,
                Step::Observation(_) => Vec::new(),
            })
            .map(|detail| detail.name)
            .collect::<Vec<_>>()
    };
    let nothing_heard = 0;
    let [unheard, late] = EARLY_EXPLANATIONS.map(|names| names.to_vec());
    assert_eq!(explained(nothing_heard), unheard);
    assert_eq!(explained(5), late);
}
