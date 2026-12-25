use crustacean_runtime::event::Value;

use crate::urgency::{Motive, Urgency};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Switch {
    Off,
    On,
}

impl Switch {
    pub fn is_on(self) -> bool {
        self == Self::On
    }

    pub fn or(self, other: Self) -> Self {
        match self {
            Self::On => Self::On,
            Self::Off => other,
        }
    }
}

impl From<Switch> for Value {
    fn from(switch: Switch) -> Self {
        Self::Number(switch as i64)
    }
}

#[derive(Clone, Debug)]
#[repr(C)]
pub struct Tuning {
    pub urgencies: [Urgency; Motive::ALL.len()],
    pub team_size: i32,
    pub region_team_size: i32,
    pub moves_per_source: f64,
    pub moves_per_destination: f64,
    pub wiggles_per_source: f64,
    pub merges_per_team: f64,
    pub source_fetches: i32,
    pub balancing_moves: i32,
    pub balancing_attempts: i32,
    pub hot_shards: i32,
    pub read_moves_per_source: i32,
    pub counted_servers: f64,
    pub total_needed_servers: Switch,
    pub encoded_locations: Switch,
    pub physical_shards: Switch,
    pub physical_experiment: Switch,
    pub storage_queue_aware: Switch,
    pub prefer_idle_readers: Switch,
    pub read_sampling: Switch,
    pub verbose: Switch,
    pub counters_summarized: Switch,
    pub minimum_shard_bytes: i64,
    pub window_samples: i64,
    pub empty_read_penalty: i64,
    pub physical_move_odds: f64,
    pub unhealthy_best_odds: f64,
    pub redundant_best_odds: f64,
    pub healthy_penalty: f64,
    pub unhealthy_penalty: f64,
    pub critical_penalty: f64,
    pub least_space_ratio: f64,
    pub overload_pause: f64,
    pub stuck_pause: f64,
    pub retry_pause: f64,
    pub checkup_interval: f64,
    pub metrics_interval: f64,
    pub logging_interval: f64,
    pub counting_interval: f64,
    pub rate_interval: f64,
    pub shortest_balancing_interval: f64,
    pub longest_balancing_interval: f64,
    pub switch_interval: f64,
    pub read_difference: f64,
    pub read_shard_fraction: f64,
    pub least_shard_reads: f64,
    pub least_cpu: f64,
}
