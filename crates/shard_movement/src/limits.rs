use crustacean_core::key::KeyRange;

use crate::{
    metrics::{Metrics, UNLIMITED},
    tuning::Switch,
};

pub const KEY_SERVERS: &[u8] = b"\xff/keyServers/";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Bounds {
    pub max: Metrics,
    pub min: Metrics,
    pub error: Metrics,
}

impl Bounds {
    pub const UNTRACKED: Self = Self {
        max: Metrics {
            bytes: -1,
            ..Metrics::UNLIMITED
        },
        min: Metrics {
            bytes: -1,
            bytes_written: 0,
            ios: 0,
            bytes_read: 0,
            reads: 0,
        },
        error: Metrics {
            bytes: -1,
            ..Metrics::UNLIMITED
        },
    };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Traffic {
    Low,
    Normal,
    High,
}

impl Traffic {
    pub fn name(self) -> &'static str {
        match self {
            Self::Low => "Low",
            Self::Normal => "Normal",
            Self::High => "High",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Heat {
    Cool,
    Hot,
}

#[derive(Clone, Copy, Debug)]
pub struct Watch {
    pub bounds: Bounds,
    pub heat: Heat,
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Limits {
    pub busy_writes: i64,
    pub quiet_writes: i64,
    pub hot_reads: i64,
    pub hot_read_count: i64,
    pub read_count_step: i64,
    pub key_server_bytes: i64,
    pub size_ratio: i64,
    pub smallest_shard: i64,
    pub bytes_per_root: i64,
    pub largest_shard: i64,
    pub largest_big_shard: i64,
    pub big_shards: Switch,
    pub read_density: f64,
    pub average_interval: f64,
    pub read_jitter: f64,
}

impl Limits {
    pub fn traffic(&self, metrics: &Metrics) -> Traffic {
        match metrics.bytes_written {
            written if written > self.busy_writes => Traffic::High,
            written if written < self.quiet_writes => Traffic::Low,
            _ => Traffic::Normal,
        }
    }

    pub fn shard_size(&self, database_bytes: f64) -> i64 {
        let root = database_bytes.max(0.0).sqrt() as i64;
        let grown = (self.smallest_shard + root * self.bytes_per_root) * self.size_ratio;
        let size = grown.min(self.largest_shard);
        match self.big_shards {
            Switch::On => size.max(self.largest_big_shard),
            Switch::Off => size,
        }
    }

    pub fn shard_bounds(&self, shard: &KeyRange, shard_size: i64) -> Bounds {
        let largest = match shard.begin().as_ref() >= KEY_SERVERS {
            true => self.key_server_bytes,
            false => shard_size,
        };
        let smallest = match shard.begin().is_empty() {
            true => 0,
            false => shard_size / self.size_ratio,
        };
        Bounds {
            max: Metrics {
                bytes: largest,
                ..Metrics::UNLIMITED
            },
            min: Metrics::of_bytes(smallest),
            error: Metrics {
                bytes: largest / self.size_ratio / 3,
                ..Metrics::UNLIMITED
            },
        }
    }

    pub fn watch(&self, known: Option<Metrics>, traffic: Traffic) -> Watch {
        known.map_or(
            Watch {
                bounds: Bounds::UNTRACKED,
                heat: Heat::Cool,
            },
            |metrics| self.watch_from(metrics, traffic),
        )
    }

    fn watch_from(&self, metrics: Metrics, traffic: Traffic) -> Watch {
        let bytes = metrics.bytes as f64;
        let shrunk = (self.smallest_shard as f64).mul_add(-0.1, bytes);
        let (least_written, most_written, written_error) = match traffic {
            Traffic::Low => (0, self.quiet_writes, self.quiet_writes / 4),
            Traffic::Normal => (self.quiet_writes, self.busy_writes, self.quiet_writes / 4),
            Traffic::High => (self.busy_writes, UNLIMITED, self.busy_writes / 4),
        };
        let dense = self.read_density * bytes * self.average_interval;
        let heat = match metrics.bytes_read <= self.hot_reads || metrics.bytes_read as f64 <= dense
        {
            true => Heat::Cool,
            false => Heat::Hot,
        };
        let (least_read, most_read) = match heat {
            Heat::Cool => (
                0,
                ((dense * (1.0 + self.read_jitter)) as i64).max(self.hot_reads),
            ),
            Heat::Hot => ((dense * (1.0 - self.read_jitter)) as i64, UNLIMITED),
        };
        Watch {
            bounds: Bounds {
                max: Metrics {
                    bytes: ((bytes * 1.1) as i64).max(self.smallest_shard),
                    bytes_written: most_written,
                    ios: UNLIMITED,
                    bytes_read: most_read,
                    reads: metrics.reads + self.read_count_step,
                },
                min: Metrics {
                    bytes: ((bytes * 0.9) as i64).min((shrunk as i64).max(0)),
                    bytes_written: least_written,
                    ios: 0,
                    bytes_read: least_read,
                    reads: (metrics.reads - self.read_count_step).max(0),
                },
                error: Metrics {
                    bytes: (bytes * 0.1) as i64,
                    bytes_written: written_error,
                    ios: UNLIMITED,
                    bytes_read: least_read / 4,
                    reads: (metrics.reads as f64 * 0.25) as i64,
                },
            },
            heat: match metrics.reads > self.hot_read_count {
                true => Heat::Hot,
                false => heat,
            },
        }
    }
}
