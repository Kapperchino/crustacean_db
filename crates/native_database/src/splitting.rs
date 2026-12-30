use std::rc::Rc;

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_native_client::chart::Direction;
use crustacean_runtime::{
    conveyor::Conveyor,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    shared::Shared,
};
use crustacean_wire::{
    domain::Flag,
    interface::storage::{SplitMetricsReply, SplitMetricsRequest, StorageMetrics},
};
use futures::FutureExt;

use crate::{
    atlas::{Keepers, channel},
    circle::{Council, Weighed},
    database::NativeDatabase,
    locating::{Bearing, keepers_of_range},
    message::LATEST,
    proxies::Generation,
    tenant::Domain,
    trail::Trail,
};

const END: Fault = Fault::genuine(ErrorCode::END_OF_STREAM);
const DISORDER: Fault = Fault::genuine(ErrorCode::ALL_ALTERNATIVES_FAILED);
const NOTHING: StorageMetrics = StorageMetrics {
    bytes: 0,
    bytes_written_per_ksecond: 0,
    ios_per_ksecond: 0,
    bytes_read_per_ksecond: 0,
    operations_read_per_ksecond: 0,
};

impl Weighed for SplitMetricsReply {}

#[derive(Clone, Debug, PartialEq)]
pub struct Portion {
    pub limit: StorageMetrics,
    pub smallest: i32,
}

pub struct Splits {
    points: Rc<Conveyor<Bytes>>,
    _walk: Shared<()>,
}

#[derive(Clone)]
struct Reached {
    begin: Bytes,
    last: Bytes,
    used: StorageMetrics,
}

struct Stretch {
    points: Vec<Bytes>,
    reached: Reached,
    is_last: bool,
}

struct Walk {
    database: NativeDatabase,
    range: KeyRange,
    portion: Portion,
    points: Rc<Conveyor<Bytes>>,
}

fn is_small(used: &StorageMetrics, limit: &StorageMetrics, unfair_share: f64) -> bool {
    let pairs = [
        (used.bytes, limit.bytes),
        (
            used.bytes_written_per_ksecond,
            limit.bytes_written_per_ksecond,
        ),
        (used.ios_per_ksecond, limit.ios_per_ksecond),
        (used.bytes_read_per_ksecond, limit.bytes_read_per_ksecond),
        (
            used.operations_read_per_ksecond,
            limit.operations_read_per_ksecond,
        ),
    ];
    pairs
        .iter()
        .all(|(used, limit)| *used <= (*limit as f64 * unfair_share) as i64)
}

impl Walk {
    async fn stretch(&self, from: &Reached) -> Result<Stretch, Fault> {
        let bearing = Bearing {
            channel: channel::SPLIT_METRICS,
            version: LATEST,
            generation: Generation::Regular,
            domain: Domain::Cluster,
            trail: Trail::default(),
        };
        let end = self.range.end();
        let (forward, most) = (Direction::Forward, self.database.tuning().shards_at_once);
        let located =
            keepers_of_range(&self.database, &from.begin, end, forward, most, bearing).await?;
        let covered = located.last().map(|located| located.end.clone());
        let covered = covered.ok_or(DISORDER)?;
        let is_last = covered >= *end;
        let shards = located.len();
        let mut stretch = Stretch {
            points: Vec::new(),
            reached: Reached {
                begin: covered,
                ..from.clone()
            },
            is_last,
        };
        for (index, shard) in located.into_iter().enumerate() {
            let Keepers(circle) = shard.place;
            let range = self.range.since(&shard.begin).until(&shard.end);
            let (limits, used) = (self.portion.limit.clone(), stretch.reached.used.clone());
            let smallest = Some(self.portion.smallest);
            let request = move |reply| SplitMetricsRequest {
                range: range.clone(),
                limits: limits.clone(),
                used: used.clone(),
                estimated: NOTHING,
                is_last_shard: Flag::from(is_last && index + 1 == shards),
                reply,
                minimum_split_bytes: smallest,
            };
            let council = Council::new(circle, channel::SPLIT_METRICS, request);
            let split = council.balanced(None).await?;
            let is_ordered = split
                .splits
                .first()
                .is_none_or(|first| *first > stretch.reached.last);
            is_ordered.then_some(()).ok_or(DISORDER)?;
            stretch.points.extend(split.splits.iter().cloned());
            stretch.reached.last = split.splits.last().cloned().unwrap_or(stretch.reached.last);
            stretch.reached.used = split.used.clone();
        }
        Ok(self.trimmed(stretch))
    }

    fn trimmed(&self, mut stretch: Stretch) -> Stretch {
        let is_small = is_small(
            &stretch.reached.used,
            &self.portion.limit,
            self.database.tuning().unfair_share,
        );
        if stretch.is_last && is_small && stretch.points.len() > 1 {
            stretch.points.pop();
        }
        stretch
    }

    async fn excused(&self, fault: Fault) -> Result<(), Fault> {
        match fault.code {
            ErrorCode::WRONG_SHARD_SERVER | ErrorCode::ALL_ALTERNATIVES_FAILED => {
                let atlas = self.database.atlas();
                atlas.forget_between(self.range.begin(), self.range.end());
                let host = self.database.host();
                host.pause(
                    self.database.tuning().retry_delay,
                    Priority::DATA_DISTRIBUTION,
                )
                .await
            }
            _ => Err(fault),
        }
    }

    async fn go(self) -> Result<(), Fault> {
        let walked = self.walked().await;
        self.points.end(walked.err().unwrap_or(END));
        walked
    }

    async fn walked(&self) -> Result<(), Fault> {
        let begin = self.range.begin().clone();
        self.points.put(begin.clone());
        let mut open = Some(Reached {
            last: begin.clone(),
            begin,
            used: NOTHING,
        });
        while let Some(reached) = open.take() {
            open = match self.stretch(&reached).await {
                Ok(stretch) => {
                    let points = stretch.points.into_iter();
                    points.for_each(|point| self.points.put(point));
                    (!stretch.is_last).then_some(stretch.reached)
                }
                Err(fault) => {
                    self.excused(fault).await?;
                    Some(reached)
                }
            };
        }
        self.points.put(self.range.end().clone());
        Ok(())
    }
}

impl Splits {
    pub fn of(database: &NativeDatabase, range: KeyRange, portion: Portion) -> Self {
        let points = Rc::<Conveyor<Bytes>>::default();
        let walk = Walk {
            database: database.clone(),
            range,
            portion,
            points: points.clone(),
        };
        Self {
            points,
            _walk: Shared::launch(walk.go()),
        }
    }

    pub fn next(&self) -> Operation<Bytes> {
        let points = self.points.clone();
        async move { points.next().await }.boxed_local()
    }
}
