use std::rc::Rc;

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode, key::KeyRange, metrics::Metrics, protocol::Continuation, version::Version,
};
use crustacean_native_client::chart::Direction;
use crustacean_native_database::{
    atlas::{Keepers, channel},
    circle::{Circle, Council},
    database::NativeDatabase,
    locating::{Bearing, keepers_of_range},
    proxies::Generation,
    tenant::Domain,
    trail::Trail,
};
use crustacean_native_network::service::Remote;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    priority::Priority,
};
use crustacean_shard_movement::{
    limits::Bounds, partition::span, survey::Reading, territory::HotRange,
};
use crustacean_wire::{
    domain::Flag,
    interface::storage::{
        ReadHotRangesRequest, SplitMetricsRequest, StorageMetrics, WaitMetricsRequest,
    },
    reply::{ReplyPromise, Request},
};
use futures::{StreamExt, future::try_join_all, stream::FuturesUnordered};

const LATEST: Version = Version(-2);
const MOST_PARTS: i32 = 100;
const CROWDED_DELAY: f64 = 15.0;
const RETRY_DELAY: f64 = 0.01;
const UNFAIR_SHARE: f64 = 2.0 / 3.0;
const ALL_FAILED: Fault = Fault::genuine(ErrorCode::ALL_ALTERNATIVES_FAILED);
const UNBOUNDED: Metrics = Metrics {
    bytes: -1,
    bytes_written: 0,
    ios: 0,
    bytes_read: 0,
    reads: 0,
};
const NOTHING: Metrics = Metrics {
    bytes: 0,
    ..UNBOUNDED
};

#[derive(Clone)]
struct Part {
    range: KeyRange,
    circle: Rc<Circle>,
}

fn sent(metrics: Metrics) -> StorageMetrics {
    StorageMetrics {
        bytes: metrics.bytes,
        bytes_written_per_ksecond: metrics.bytes_written,
        ios_per_ksecond: metrics.ios,
        bytes_read_per_ksecond: metrics.bytes_read,
        operations_read_per_ksecond: metrics.reads,
    }
}

fn received(metrics: &StorageMetrics) -> Metrics {
    Metrics {
        bytes: metrics.bytes,
        bytes_written: metrics.bytes_written_per_ksecond,
        ios: metrics.ios_per_ksecond,
        bytes_read: metrics.bytes_read_per_ksecond,
        reads: metrics.operations_read_per_ksecond,
    }
}

fn moves_on(fault: Fault) -> Result<(), Fault> {
    match fault.code {
        ErrorCode::WRONG_SHARD_SERVER
        | ErrorCode::ALL_ALTERNATIVES_FAILED
        | ErrorCode::FUTURE_VERSION => Ok(()),
        _ => Err(fault),
    }
}

#[derive(Clone)]
pub struct Surveys(pub NativeDatabase);

impl Surveys {
    async fn parts(&self, keys: &KeyRange, channel: u32) -> Result<Vec<Part>, Fault> {
        let bearing = Bearing {
            channel,
            version: LATEST,
            generation: Generation::Regular,
            domain: Domain::Cluster,
            trail: Trail::default(),
        };
        let (begin, end, forward) = (keys.begin(), keys.end(), Direction::Forward);
        let located = keepers_of_range(&self.0, begin, end, forward, MOST_PARTS, bearing).await?;
        let located = located.into_iter();
        let parts = located.map(|located| {
            let Keepers(circle) = located.place;
            let range = keys.since(&located.begin).until(&located.end);
            Part { range, circle }
        });
        Ok(parts.collect())
    }

    async fn retry(&self, keys: &KeyRange, delay: f64) -> Result<(), Fault> {
        self.0.atlas().forget_between(keys.begin(), keys.end());
        let host = self.0.host();
        host.pause(delay, Priority::DATA_DISTRIBUTION).await
    }

    pub async fn read(self, keys: KeyRange, bounds: Bounds, pieces: i32) -> Result<Reading, Fault> {
        let mut reading = None;
        while reading.is_none() {
            let parts = self.parts(&keys, channel::METRICS).await?;
            let found = parts.len() as i32;
            reading = match (found == pieces || pieces < 0, found >= MOST_PARTS) {
                (false, _) => Some(Reading::Fragmented(found)),
                (true, true) => {
                    self.0.host().report(
                        Event::new(Severity::Warning, c"WaitStorageMetricsPenalty")
                            .unnamed()
                            .detail(c"Keys", &keys)
                            .detail(c"Limit", i64::from(MOST_PARTS))
                            .detail(c"LocationSize", i64::from(found)),
                    );
                    self.retry(&keys, CROWDED_DELAY).await?;
                    None
                }
                (true, false) => match self.watched(parts, bounds).await {
                    Ok(metrics) => Some(Reading::Measured(metrics)),
                    Err(fault) => {
                        moves_on(fault)?;
                        self.retry(&keys, RETRY_DELAY).await?;
                        None
                    }
                },
            };
        }
        reading.ok_or(Fault::INTERNAL)
    }

    async fn watched(&self, parts: Vec<Part>, bounds: Bounds) -> Result<Metrics, Fault> {
        match &parts[..] {
            [part] => measured(part, bounds.min, bounds.max).await,
            _ => watched_together(&parts, bounds).await,
        }
    }

    pub async fn split_points(
        self,
        keys: KeyRange,
        limit: Metrics,
        estimate: Metrics,
        smallest: i32,
    ) -> Result<Vec<Bytes>, Fault> {
        let mut points = None;
        while points.is_none() {
            let parts = self.parts(&keys, channel::SPLIT_METRICS).await?;
            points = match parts.len() as i32 >= MOST_PARTS {
                true => {
                    self.retry(&keys, CROWDED_DELAY).await?;
                    None
                }
                false => {
                    let split = Split {
                        surveys: &self,
                        limit,
                        estimate,
                        smallest,
                    };
                    match split.divide(&keys, &parts).await {
                        Ok(points) => Some(points),
                        Err(fault) => {
                            moves_on(fault)?;
                            self.retry(&keys, RETRY_DELAY).await?;
                            None
                        }
                    }
                }
            };
        }
        points.ok_or(Fault::INTERNAL)
    }

    pub async fn hot_ranges(self, keys: KeyRange) -> Result<Vec<HotRange>, Fault> {
        let mut ranges = None;
        while ranges.is_none() {
            let parts = self.parts(&keys, channel::HOT_RANGES).await?;
            let asked = parts.iter().map(|part| {
                self.asked(part, channel::HOT_RANGES, |reply| ReadHotRangesRequest {
                    range: part.range.clone(),
                    reply,
                    kind: 0,
                    chunk_count: 1,
                })
            });
            ranges = match try_join_all(asked).await {
                Ok(replies) => Some(replies),
                Err(fault) => {
                    moves_on(fault)?;
                    self.retry(&keys, RETRY_DELAY).await?;
                    None
                }
            };
        }
        let ranges = ranges.unwrap_or_default().into_iter();
        let ranges = ranges.flat_map(|reply| reply.ranges);
        let ranges = ranges.map(|range| HotRange {
            keys: range.range,
            density: range.density,
            bandwidth: range.read_bandwidth,
        });
        Ok(ranges.collect())
    }

    async fn asked<Q: Request>(
        &self,
        part: &Part,
        channel: u32,
        request: impl Fn(ReplyPromise<Q::Reply>) -> Q,
    ) -> Result<Q::Reply, Fault>
    where
        Q::Reply: Clone + 'static,
    {
        let members = part.circle.members();
        let start = self.0.host().between(0..members.len().max(1) as i64) as usize;
        let turns = members.iter().cycle().skip(start).take(members.len());
        let mut answer = Err(ALL_FAILED);
        let mut turns = turns.map(|member| member.interface.channel(channel));
        let mut next = turns.next();
        while let Some(place) = next.filter(|_| answer.is_err()) {
            let remote: Remote<Q> = Remote::at(self.0.network(), place);
            answer = remote
                .attempt(&request)
                .await
                .map_err(|fault| match fault.code {
                    ErrorCode::REQUEST_MAYBE_DELIVERED => ALL_FAILED,
                    _ => fault,
                });
            next = turns.next();
        }
        answer
    }
}

async fn measured(part: &Part, least: Metrics, most: Metrics) -> Result<Metrics, Fault> {
    let range = part.range.clone();
    let request = move |reply| WaitMetricsRequest {
        range: range.clone(),
        minimum: sent(least),
        maximum: sent(most),
        reply,
        tenant: Domain::Cluster.info(),
        minimum_version: LATEST,
    };
    let council = Council::new(part.circle.clone(), channel::METRICS, request);
    let metrics = council.balanced(None).await?;
    Ok(received(&metrics))
}

struct Drift {
    place: usize,
    metrics: Metrics,
}

async fn drifted(
    place: usize,
    part: Part,
    known: Metrics,
    tolerance: Metrics,
) -> Result<Drift, Fault> {
    let metrics = measured(&part, known - tolerance, known + tolerance).await?;
    Ok(Drift { place, metrics })
}

async fn watched_together(parts: &[Part], bounds: Bounds) -> Result<Metrics, Fault> {
    let first = parts.iter().map(|part| measured(part, NOTHING, UNBOUNDED));
    let mut known = try_join_all(first).await?;
    let count = parts.len() as f64;
    let tolerance = bounds.error * (0.5 / count);
    let slack = tolerance * (count - 1.0);
    let (least, most) = (bounds.min - slack, bounds.max + slack);
    let watch =
        |place: usize, known: Metrics| drifted(place, parts[place].clone(), known, tolerance);
    let total = |known: &[Metrics]| known.iter().copied().sum::<Metrics>();
    let mut watches: FuturesUnordered<_> = known
        .iter()
        .enumerate()
        .map(|(place, known)| watch(place, *known))
        .collect();
    while total(&known).fits(&most) && least.fits(&total(&known)) {
        let Drift { place, metrics } = watches.next().await.ok_or(Fault::INTERNAL)??;
        known[place] = metrics;
        watches.push(watch(place, metrics));
    }
    Ok(total(&known))
}

struct Split<'a> {
    surveys: &'a Surveys,
    limit: Metrics,
    estimate: Metrics,
    smallest: i32,
}

struct Progress {
    points: Vec<Bytes>,
    used: Metrics,
}

impl Split<'_> {
    async fn within(
        &self,
        part: &Part,
        is_last: Flag,
        mut progress: Progress,
    ) -> Result<Progress, Fault> {
        let mut begin = Some(part.range.begin().clone());
        while let Some(from) = begin.take() {
            let (used, range) = (progress.used, span(&from, part.range.end()));
            let request = |reply| SplitMetricsRequest {
                range: range.clone(),
                limits: sent(self.limit),
                used: sent(used),
                estimated: sent(self.estimate),
                is_last_shard: is_last,
                reply,
                minimum_split_bytes: Some(self.smallest),
            };
            let split = self
                .surveys
                .asked(part, channel::SPLIT_METRICS, request)
                .await?;
            let is_ordered = split.splits.first() > progress.points.last();
            if !split.splits.is_empty() && !is_ordered {
                Err(ALL_FAILED)?;
            }
            begin = split
                .splits
                .last()
                .filter(|_| split.more == Continuation::More)
                .cloned();
            progress.points.extend(split.splits);
            progress.used = received(&split.used);
        }
        Ok(progress)
    }

    async fn divide(&self, keys: &KeyRange, parts: &[Part]) -> Result<Vec<Bytes>, Fault> {
        let mut progress = Progress {
            points: vec![keys.begin().clone()],
            used: Metrics::default(),
        };
        for (place, part) in parts.iter().enumerate() {
            let is_last = Flag::from(place + 1 == parts.len());
            progress = self.within(part, is_last, progress).await?;
        }
        let Progress { mut points, used } = progress;
        if used.fits(&(self.limit * UNFAIR_SHARE)) && points.len() > 1 {
            points.pop();
        }
        points.push(keys.end().clone());
        Ok(points)
    }
}
