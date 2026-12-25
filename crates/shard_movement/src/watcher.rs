use std::rc::Rc;

use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{
    assertion::asserting,
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::{Hosted, Operation, Setting},
    priority::Priority,
};
use futures::{
    FutureExt, TryFutureExt,
    future::{LocalBoxFuture, ready, select_all},
};

use crate::{
    jobs::Job,
    limits::{Bounds, Heat, KEY_SERVERS, Limits, Traffic},
    measurement::{Gauge, Measurement},
    merging::{Plan, Planner},
    metrics::{Metrics, UNLIMITED},
    ownership::Tenure,
    patience::Patience,
    reasons::{BROKEN_PROMISE, TRACKER_CANCELLED},
    survey::{Meter, Reading, Survey},
    team::describe_teams,
    territory::{Change, Novelty, Residence, Territory, Wish},
    tracker::{Division, ShardTracker},
    urgency::{Cause, Motive},
};

type Judgement = LocalBoxFuture<'static, Result<Verdict, Fault>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    Unsettled,
    Replaced,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fit {
    Good,
    Small,
    Large(Cause),
}

pub struct Watcher<T: Territory> {
    tracker: Rc<ShardTracker<T>>,
    keys: KeyRange,
    gauge: Gauge,
}

impl<T: Territory> Clone for Watcher<T> {
    fn clone(&self) -> Self {
        Self {
            tracker: self.tracker.clone(),
            keys: self.keys.clone(),
            gauge: self.gauge.clone(),
        }
    }
}

impl<T: Territory> Watcher<T> {
    pub fn new(tracker: &Rc<ShardTracker<T>>, keys: &KeyRange, gauge: &Gauge) -> Self {
        Self {
            tracker: tracker.clone(),
            keys: keys.clone(),
            gauge: gauge.clone(),
        }
    }

    pub async fn watch(self) -> Result<(), Fault> {
        self.tracker()?.territory.opening().await?;
        if self.gauge.get().is_none() {
            self.gauge.next_change().await?;
        }
        let territory = &self.tracker()?.territory;
        if territory.shard_size().is_none() {
            territory.resizing().await?;
        }
        territory.pause(0.0, Priority::DATA_DISTRIBUTION).await?;
        let outcome = asserting(self.settle()).await;
        self.answer_for(outcome)
    }

    pub async fn measure(self, novelty: Novelty) -> Result<(), Fault> {
        let survey = Survey::new(&self, &self.keys, &self.gauge);
        self.tracker
            .territory
            .pause(0.0, Priority::DATA_DISTRIBUTION)
            .await?;
        let outcome = asserting(self.follow(survey, novelty)).await;
        self.answer_for(outcome)
    }

    pub async fn check_regions(self) -> Result<(), Fault> {
        self.tracker()?.territory.opening().await?;
        let tracker = self.tracker()?;
        let territory = &tracker.territory;
        let tuning = territory.tuning();
        let expected = tracker.shard_count() as f64 / f64::from(tuning.region_check_rate);
        let wait = territory.uniform() * expected;
        territory.pause_about(wait, Priority::DEFAULT_DELAY).await?;
        let territory = &self.tracker()?.territory;
        let Tenure { owners, previous } = territory.tenure(&self.keys);
        if (owners.len() as i64) < i64::from(tuning.regions) {
            territory.report(
                Event::new(Severity::Warning, c"ShardUsableRegionMismatch")
                    .repeated(Repetition::OncePerFiveSeconds)
                    .detail(c"NewTeamSize", owners.len())
                    .detail(c"PreviousTeamSize", previous.len())
                    .detail(c"NewServers", describe_teams(&owners))
                    .detail(c"PreviousServers", describe_teams(&previous))
                    .detail(c"UsableRegion", i64::from(tuning.regions))
                    .detail(c"Shard", &self.keys),
            );
            territory.relocate(Wish {
                keys: &self.keys,
                motive: Motive::PopulateRegion,
                cause: Cause::Other,
            });
        }
        Ok(())
    }

    fn tracker(&self) -> Result<&Rc<ShardTracker<T>>, Fault> {
        match self.tracker.territory.is_withdrawn() {
            true => Err(Fault::genuine(TRACKER_CANCELLED)),
            false => Ok(&self.tracker),
        }
    }

    fn answer_for(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        if let Err(fault) = outcome
            && ![ErrorCode::OPERATION_CANCELLED, TRACKER_CANCELLED].contains(&fault.code)
        {
            self.tracker()?.territory.fail(fault);
        }
        outcome
    }

    async fn follow(
        &self,
        mut survey: Survey<'_, Self>,
        mut novelty: Novelty,
    ) -> Result<(), Fault> {
        loop {
            let watch = survey.watch();
            if watch.heat == Heat::Hot {
                self.tracker()?.hot.send(self.keys.clone());
            }
            let measurement = survey.next(&watch.bounds).await?;
            if let Some(old) = self.gauge.get() {
                self.register(old.metrics, measurement.metrics, novelty)?;
                novelty = Novelty::Known;
            }
            self.gauge.set(measurement);
        }
    }

    fn register(&self, old: Metrics, new: Metrics, novelty: Novelty) -> Result<(), Fault> {
        let tracker = self.tracker()?;
        let bytes = new.bytes - old.bytes;
        tracker.grow(bytes);
        let territory = &tracker.territory;
        let physical_shards = territory.tuning().physical_shards;
        let residence = physical_shards.is_on().then(|| {
            territory.residence(Change {
                keys: &self.keys,
                new,
                old,
                novelty,
            })
        });
        if residence == Some(Residence::MustLeave) {
            territory.relocate(Wish {
                keys: &self.keys,
                motive: Motive::EnforceMoveOutOfPhysicalShard,
                cause: Cause::Other,
            });
        }
        tracker.grow_system(&self.keys, bytes);
        Ok(())
    }

    async fn settle(&self) -> Result<(), Fault> {
        let territory = &self.tracker.territory;
        let since = self.gauge.get().map(|known| known.quiet_since);
        let length = territory.tuning().merging.patience;
        let mut patience = Patience::new(territory.clone(), length, since);
        let mut verdict = self.evaluate(&mut patience).await?;
        while verdict == Verdict::Unsettled {
            territory.pause(0.0, Priority::DATA_DISTRIBUTION).await?;
            verdict = self.evaluate(&mut patience).await?;
        }
        Ok(())
    }

    async fn evaluate(&self, patience: &mut Patience<T>) -> Result<Verdict, Fault> {
        let territory = &self.tracker()?.territory;
        let known = self.known();
        let shard_size = self.shard_size();
        let bounds = territory
            .tuning()
            .limits
            .shard_bounds(&self.keys, shard_size);
        let mut changes = vec![
            unsettled(self.gauge.next_change().boxed_local()),
            unsettled(territory.resizing()),
        ];
        match (self.fit(&known, &bounds), territory.lacks_healthy_teams()) {
            (Fit::Small, false) => {
                let over = patience.insist(known.quiet_since);
                changes.push(match patience.is_over() {
                    true => self.merge(known, shard_size),
                    false => unsettled(over.boxed_local()),
                });
            }
            (Fit::Small, true) => {
                patience.relent();
                changes.push(unsettled(territory.healthy_teams_change()));
            }
            (Fit::Large(cause), _) => {
                patience.relent();
                let split = Job::start(self.clone().split(known, bounds, cause));
                changes.push(async move { split.outcome().await }.boxed_local());
            }
            (Fit::Good, _) => patience.relent(),
        }
        select_all(changes).await.0
    }

    fn known(&self) -> Measurement {
        self.gauge.get().expect("an evaluated shard is measured")
    }

    fn shard_size(&self) -> i64 {
        self.tracker
            .territory
            .shard_size()
            .expect("the shard size is known")
    }

    fn fit(&self, known: &Measurement, bounds: &Bounds) -> Fit {
        let traffic = self
            .tracker
            .territory
            .tuning()
            .limits
            .traffic(&known.metrics);
        let bytes = known.metrics.bytes;
        let system = self.keys.begin().as_ref() >= KEY_SERVERS;
        match traffic {
            Traffic::High if !system => Fit::Large(Cause::WriteSplit),
            _ if bytes > bounds.max.bytes => Fit::Large(Cause::SizeSplit),
            Traffic::Low if bytes < bounds.min.bytes && self.tracker.has_partner(&self.keys) => {
                Fit::Small
            }
            _ => Fit::Good,
        }
    }

    fn merge(&self, known: Measurement, shard_size: i64) -> Judgement {
        let tracker = &self.tracker;
        let territory = &tracker.territory;
        let tuning = territory.tuning();
        let now = territory.now();
        let action = territory.random_id();
        let quiet_time = tuning.merging.quiet_time;
        if tuning.merging.earliest > quiet_time && now - known.quiet_since < quiet_time {
            let severity = match territory.setting() {
                Setting::Simulated => Severity::Error,
                Setting::Real => Severity::Alarm,
            };
            territory.report(
                Event::new(severity, c"ShardMergeTooSoon")
                    .detail(c"Keys", &self.keys)
                    .detail(c"LastLowBandwidthStartTime", known.quiet_since),
            );
        }
        let mut planner = Planner {
            surroundings: &**tracker,
            limits: &tuning.limits,
            merging: &tuning.merging,
            shard_size,
            now,
            action,
            shard: self.keys.clone(),
            events: Vec::new(),
        };
        let plan = planner.plan(&self.gauge, known);
        planner
            .events
            .into_iter()
            .for_each(|event| territory.report(event));
        match plan {
            Plan::Await(gauge) => {
                let change = gauge.next_change();
                let change = change.or_else(|fault| {
                    ready(match fault.code {
                        BROKEN_PROMISE => Ok(()),
                        _ => Err(fault),
                    })
                });
                unsettled(change.boxed_local())
            }
            Plan::Merge(merger) => {
                tracker.merge(&self.keys, merger);
                ready(Ok(Verdict::Replaced)).boxed_local()
            }
        }
    }

    async fn split(
        self,
        known: Measurement,
        bounds: Bounds,
        cause: Cause,
    ) -> Result<Verdict, Fault> {
        let territory = &self.tracker.territory;
        let tuning = territory.tuning();
        let metrics = known.metrics;
        let limit = Metrics {
            bytes: bounds.max.bytes / 2,
            bytes_written: match self.keys.begin().as_ref() >= KEY_SERVERS {
                true => UNLIMITED,
                false => tuning.split_writes,
            },
            ios: UNLIMITED,
            bytes_read: UNLIMITED,
            reads: 0,
        };
        let points = territory.split_points(&self.keys, &limit, &metrics).await?;
        let shards = points.len() - 1;
        territory.report(
            Event::info(c"RelocateShardStartSplit")
                .once_per_second()
                .detail(c"Begin", self.keys.begin())
                .detail(c"End", self.keys.end())
                .detail(c"MaxBytes", bounds.max.bytes)
                .detail(c"MetricsBytes", metrics.bytes)
                .detail(c"Bandwidth", tuning.limits.traffic(&metrics).name())
                .detail(c"BytesWrittenPerKSec", metrics.bytes_written)
                .detail(c"NumShards", shards),
        );
        match shards > 1 {
            true => {
                self.tracker.divide(Division {
                    shard: self.keys.clone(),
                    points,
                    bytes: self.known().metrics.bytes,
                    cause,
                });
                Ok(Verdict::Replaced)
            }
            false => {
                territory.pause(1.0, Priority::DATA_DISTRIBUTION).await?;
                Ok(Verdict::Unsettled)
            }
        }
    }
}

impl<T: Territory> Hosted for Watcher<T> {
    type Host = T;

    fn host(&self) -> &T {
        &self.tracker.territory
    }
}

impl<T: Territory> Meter for Watcher<T> {
    fn limits(&self) -> &Limits {
        &self.tracker.territory.tuning().limits
    }

    fn read(&self, keys: &KeyRange, bounds: &Bounds, pieces: i32) -> Operation<Reading> {
        self.tracker().map_or_else(
            |fault| ready(Err(fault)).boxed_local(),
            |tracker| tracker.territory.read_metrics(keys, bounds, pieces),
        )
    }
}

fn unsettled(change: Operation<()>) -> Judgement {
    change.map_ok(|()| Verdict::Unsettled).boxed_local()
}
