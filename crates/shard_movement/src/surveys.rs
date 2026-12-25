use std::rc::Rc;

use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    assertion::asserting,
    fault::Fault,
    host::{Odds, Setting, Site},
    priority::Priority,
    promise::Promised,
};
use futures::future::{Either, pending, select};
use std::{future::Future, pin::pin};

use crate::{
    metrics::Metrics,
    reasons::TIMED_OUT,
    territory::Territory,
    tracker::{ShardTracker, shard_size},
    world::{HotShard, HotShards},
};

const LOST_SURVEY: Site = Site {
    component: "ShardSurvey",
    number: 1,
};

pub struct MetricsQuery {
    pub keys: KeyRange,
    pub answer: Box<dyn FnOnce(Result<Metrics, Fault>)>,
}

pub struct HottestQuery {
    pub shards: Vec<KeyRange>,
    pub least_reads: f64,
    pub most_reads: f64,
    pub answer: Box<dyn FnOnce(Result<HotShards, Fault>)>,
}

#[derive(Clone, Debug)]
pub struct ShardSummary {
    pub keys: KeyRange,
    pub metrics: Metrics,
}

pub struct ListQuery {
    pub keys: KeyRange,
    pub limit: usize,
    pub answer: Box<dyn FnOnce(Result<Vec<ShardSummary>, Fault>)>,
}

pub struct Surveyor<T: Territory>(pub Rc<ShardTracker<T>>);

impl<T: Territory> Surveyor<T> {
    pub async fn measure(self, query: MetricsQuery) -> Result<(), Fault> {
        let territory = &self.0.territory;
        let total = self
            .within(Priority::DATA_DISTRIBUTION, self.total(&query.keys))
            .await
            .map(|total| {
                total.unwrap_or_else(|| {
                    Metrics::of_bytes(shard_size(territory, self.0.database_bytes.get()))
                })
            });
        let outcome = total.map(|_| ());
        (query.answer)(total);
        outcome
    }

    pub async fn rank(self, query: HottestQuery) -> Result<(), Fault> {
        let HottestQuery {
            mut shards,
            least_reads,
            most_reads,
            answer,
        } = query;
        let territory = &self.0.territory;
        let lost = territory.setting() == Setting::Simulated
            && territory.misbehaves(LOST_SURVEY, Odds::Chance(0.01));
        let search = async {
            match lost {
                true => pending().await,
                false => self.compare(&mut shards, least_reads..=most_reads).await,
            }
        };
        let found = asserting(self.within(Priority::DEFAULT_DELAY, search)).await;
        let outcome = found.as_ref().map(|_| ()).map_err(|fault| *fault);
        answer(found.map(|found| found.unwrap_or_default()));
        outcome
    }

    pub async fn list(self, query: ListQuery) -> Result<(), Fault> {
        let search = self.summaries(&query.keys, query.limit.max(1));
        let found = asserting(self.within(Priority::DEFAULT_DELAY, search)).await;
        let outcome = found.as_ref().map(|_| ()).map_err(|fault| *fault);
        (query.answer)(found.and_then(|found| found.ok_or(Fault::genuine(TIMED_OUT))));
        outcome
    }

    async fn within<R>(
        &self,
        priority: Priority,
        work: impl Future<Output = Result<R, Fault>>,
    ) -> Result<Option<R>, Fault> {
        let territory = &self.0.territory;
        let mut work = pin!(work);
        match futures::poll!(work.as_mut()) {
            std::task::Poll::Ready(result) => result.map(Some),
            std::task::Poll::Pending => {
                let time = territory.tuning().answer_time;
                match select(work, territory.pause(time, priority)).await {
                    Either::Left((result, _)) => result.map(Some),
                    Either::Right((outcome, _)) => outcome.map(|()| None),
                }
            }
        }
    }

    async fn total(&self, keys: &KeyRange) -> Result<Metrics, Fault> {
        let mut total = self.sum(keys);
        while let Err(change) = total {
            change.await?;
            total = self.sum(keys);
        }
        Ok(total.unwrap_or_default())
    }

    fn sum(&self, keys: &KeyRange) -> Result<Metrics, Promised<()>> {
        self.0
            .gauges_within(keys)
            .iter()
            .map(|shard| {
                let known = shard.gauge.get().map(|known| known.metrics);
                known.ok_or_else(|| shard.gauge.next_change())
            })
            .sum()
    }

    async fn compare(
        &self,
        shards: &mut [KeyRange],
        wanted: std::ops::RangeInclusive<f64>,
    ) -> Result<HotShards, Fault> {
        let limit = self.0.territory.tuning().compared_shards as usize;
        if shards.len() > limit {
            (0..limit).for_each(|place| {
                let other = self.0.territory.between(place as i64..limit as i64);
                shards.swap(place, other as usize);
            });
        }
        let compared = &shards[..shards.len().min(limit)];
        let mut found = self.compare_once(compared, &wanted).await?;
        while let Err(change) = found {
            change.await?;
            found = self.compare_once(compared, &wanted).await?;
        }
        found.map_err(|_| Fault::violated("every shard is measured"))
    }

    async fn compare_once(
        &self,
        shards: &[KeyRange],
        wanted: &std::ops::RangeInclusive<f64>,
    ) -> Result<Result<HotShards, Promised<()>>, Fault> {
        let territory = &self.0.territory;
        let penalty = territory.tuning().empty_read_penalty;
        let mut hottest = Vec::new();
        let (mut least, mut most) = (-1, -1);
        let mut missing = None;
        let mut remaining = shards.iter();
        while let Some(keys) = remaining.next().filter(|_| missing.is_none()) {
            match self.sum(keys) {
                Err(change) => missing = Some(change),
                Ok(metrics) => {
                    let load = metrics.read_load(penalty);
                    if load > 0 {
                        least = least.min(load);
                        most = most.max(load);
                        hottest.extend(wanted.contains(&(load as f64)).then(|| HotShard {
                            keys: keys.clone(),
                            metrics,
                        }));
                    }
                    if let Some(turn) = territory.give_way(Priority::DEFAULT_YIELD) {
                        turn.await?;
                    }
                }
            }
        }
        Ok(missing.map_or(
            Ok(HotShards {
                shards: hottest,
                least_reads: least as f64,
                most_reads: most as f64,
            }),
            Err,
        ))
    }

    async fn summaries(&self, keys: &KeyRange, limit: usize) -> Result<Vec<ShardSummary>, Fault> {
        let mut found = self.summarize(keys, limit);
        while let Err(change) = found {
            change.await?;
            found = self.summarize(keys, limit);
        }
        found.map_err(|_| Fault::violated("every shard is measured"))
    }

    fn summarize(&self, keys: &KeyRange, limit: usize) -> Result<Vec<ShardSummary>, Promised<()>> {
        self.0
            .gauges_from(keys)
            .into_iter()
            .take(limit)
            .map(|shard| {
                shard
                    .gauge
                    .get()
                    .map(|known| ShardSummary {
                        keys: shard.keys.clone(),
                        metrics: known.metrics,
                    })
                    .ok_or_else(|| shard.gauge.next_change())
            })
            .collect()
    }
}
