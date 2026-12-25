use crustacean_core::key::KeyRange;
use crustacean_runtime::event::{Event, Severity};

use crate::{
    identity::Id,
    limits::{Limits, Traffic},
    measurement::{Gauge, Measurement},
    metrics::Metrics,
    partition::span,
    territory::Merging,
};

const SYSTEM: &[u8] = b"\xff";
const END: &[u8] = b"\xff\xff";

#[derive(Clone)]
pub struct Neighbour {
    pub keys: KeyRange,
    pub gauge: Gauge,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    Forward,
    Backward,
}

impl Direction {
    pub fn is_edge(self, keys: &KeyRange) -> bool {
        match self {
            Self::Forward => keys.end().as_ref() == END,
            Self::Backward => keys.begin().is_empty(),
        }
    }
}

pub trait Surroundings {
    fn next(&self, keys: &KeyRange, direction: Direction) -> Neighbour;
    fn can_join(&self, shard: &KeyRange, neighbour: &KeyRange, direction: Direction) -> bool;
}

#[derive(Clone)]
pub struct Merger {
    pub keys: KeyRange,
    pub total: Measurement,
    pub shards: i32,
    pub system_bytes: i64,
}

pub enum Plan {
    Await(Gauge),
    Merge(Merger),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Room {
    Enough,
    Exhausted,
}

enum Step {
    Joined(Merger),
    Final(Merger),
    Blocked(Gauge),
    Forbidden,
}

pub struct Planner<'a, S: Surroundings> {
    pub surroundings: &'a S,
    pub limits: &'a Limits,
    pub merging: &'a Merging,
    pub shard_size: i64,
    pub now: f64,
    pub action: Id,
    pub shard: KeyRange,
    pub events: Vec<Event>,
}

impl<S: Surroundings> Planner<'_, S> {
    pub fn plan(&mut self, gauge: &Gauge, total: Measurement) -> Plan {
        let alone = Merger {
            keys: self.shard.clone(),
            total,
            shards: 1,
            system_bytes: system_bytes(&self.shard, &total.metrics),
        };
        let mut merger = self.stretch_forward(alone);
        let mut step = self.step(&merger, Direction::Backward);
        while let Step::Joined(joined) = step {
            merger = joined;
            step = self.step(&merger, Direction::Backward);
        }
        match step {
            Step::Final(whole) => Plan::Merge(whole),
            Step::Blocked(gauge) if merger.shards == 1 => Plan::Await(gauge),
            _ if merger.shards == 1 => Plan::Await(gauge.clone()),
            _ => Plan::Merge(merger),
        }
    }

    fn stretch_forward(&mut self, alone: Merger) -> Merger {
        let mut merger = alone;
        let mut step = self.step(&merger, Direction::Forward);
        while let Step::Joined(joined) = step {
            merger = joined;
            step = self.step(&merger, Direction::Forward);
        }
        if let Step::Final(excess) = step {
            let undone = (merger.shards == 1).then(|| {
                self.report(c"ShardMergeUndoForward")
                    .detail(c"ShardCount", i64::from(excess.total.pieces))
                    .detail(c"EndingMetrics", excess.total.metrics.to_string())
                    .detail(c"MaxShardSize", self.shard_size)
            });
            self.events.extend(undone);
            merger.total.quiet_since = excess.total.quiet_since;
        }
        merger
    }

    fn step(&mut self, merger: &Merger, direction: Direction) -> Step {
        let next = (!direction.is_edge(&merger.keys))
            .then(|| self.surroundings.next(&merger.keys, direction))
            .filter(|next| {
                self.surroundings
                    .can_join(&self.shard, &next.keys, direction)
            });
        next.map_or(Step::Forbidden, |next| self.join(merger, next, direction))
    }

    fn join(&mut self, merger: &Merger, next: Neighbour, direction: Direction) -> Step {
        let known = next.gauge.get();
        let pieces = merger.total.pieces + known.map_or(0, |known| known.pieces);
        let bytes = merger.total.metrics.bytes + known.map_or(0, |known| known.metrics.bytes);
        let fits = pieces < self.merging.most_pieces && bytes <= self.shard_size;
        match known.filter(|_| fits) {
            None => {
                if merger.shards == 1 {
                    let kind = match direction {
                        Direction::Forward => c"ShardMergeStopForward",
                        Direction::Backward => c"ShardMergeStopBackward",
                    };
                    self.events.push(
                        self.report(kind)
                            .detail(c"MetricsPresent", i64::from(known.is_some()))
                            .detail(c"ShardCount", i64::from(pieces))
                            .detail(c"ShardSize", bytes)
                            .detail(c"MaxShardSize", self.shard_size),
                    );
                }
                Step::Blocked(next.gauge)
            }
            Some(known) => {
                let joined = Merger {
                    keys: match direction {
                        Direction::Forward => span(merger.keys.begin(), next.keys.end()),
                        Direction::Backward => span(next.keys.begin(), merger.keys.end()),
                    },
                    total: Measurement {
                        metrics: merger.total.metrics + known.metrics,
                        quiet_since: known.quiet_since,
                        pieces,
                    },
                    shards: merger.shards + 1,
                    system_bytes: merger.system_bytes + system_bytes(&next.keys, &known.metrics),
                };
                match self.room(&joined) {
                    Room::Enough => Step::Joined(joined),
                    Room::Exhausted => Step::Final(joined),
                }
            }
        }
    }

    fn room(&self, merger: &Merger) -> Room {
        let Measurement {
            metrics,
            quiet_since,
            ..
        } = merger.total;
        let least = self.limits.shard_bounds(&merger.keys, self.shard_size).min;
        let exhausted = metrics.bytes >= least.bytes
            || self.limits.traffic(&metrics) != Traffic::Low
            || self.now - quiet_since < self.merging.quiet_time
            || merger.shards >= self.merging.most_shards;
        match exhausted {
            true => Room::Exhausted,
            false => Room::Enough,
        }
    }

    fn report(&self, kind: &'static std::ffi::CStr) -> Event {
        Event::new(Severity::from(self.merging.severity), kind)
            .detail(c"ActionID", self.action)
            .detail(c"Keys", &self.shard)
    }
}

fn system_bytes(keys: &KeyRange, metrics: &Metrics) -> i64 {
    match keys.begin().as_ref() >= SYSTEM {
        true => metrics.bytes,
        false => 0,
    }
}
