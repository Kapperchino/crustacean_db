use crustacean_balancing::rules::Rules;
use crustacean_knobs::{book::Knobs, table};
use crustacean_management::database_configuration::Usual;
use crustacean_native_client::{
    admission::Limits,
    batching::{BatchPolicy, Freshness},
    cost::Tariff,
    feed::route::ReplyBuffer,
    patience::{BackoffPolicy, RefreshPolicy},
    reading::Rest,
    retreat::Growth,
    throttle::ThrottlePolicy,
    watching::Rests,
};
use crustacean_runtime::priority::Priority;
use crustacean_tenancy::creation::Limits as TenantLimits;

use crate::statistics::Habits;

const TENANT_PREFIX: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Regard {
    Heeded,
    Ignored,
}

impl From<bool> for Regard {
    fn from(is_heeded: bool) -> Self {
        match is_heeded {
            true => Self::Heeded,
            false => Self::Ignored,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Tuning {
    pub retry_delay: f64,
    pub conflict_delay: f64,
    pub version_retry: f64,
    pub reply_bytes: i32,
    pub first_pause: f64,
    pub pauses: Growth,
    pub proxy_pauses: BackoffPolicy,
    pub transaction_size: i64,
    pub limits: Limits,
    pub batches: BatchPolicy,
    pub deadline_interval: f64,
    pub most_locations: usize,
    pub refreshing: RefreshPolicy,
    pub shards_per_range: i32,
    pub shards_at_once: i32,
    pub most_watches: usize,
    pub absolute_most_watches: i64,
    pub freshness: Freshness,
    pub throttle_memory: f64,
    pub checkup_interval: f64,
    pub cache: Regard,
    pub cache_chance: f64,
    pub most_tags: usize,
    pub longest_tag: usize,
    pub sampled_reads: f64,
    pub habits: Habits,
    pub overload_rest: f64,
    pub reconnection_delay: f64,
    pub zones: Regard,
    pub datacenters: Regard,
    pub balancing: Rules,
    pub most_commit_proxies: usize,
    pub most_version_proxies: usize,
    pub middle_shard: f64,
    pub shard_smoothing: f64,
    pub unfair_share: f64,
    pub feeds: FeedTuning,
    pub most_granules: usize,
    pub most_rows: i32,
    pub map_rows: i32,
    pub map_bytes: i32,
    pub knocks: Knocks,
    pub throttling: ThrottlePolicy,
    pub tariff: Tariff,
    pub usual_roles: Usual,
    pub clusters: ClusterTuning,
    pub generation_patience: f64,
    pub answer_patience: f64,
    pub commit_patience: f64,
    pub longest_rest: f64,
    pub refreshment: Refreshment,
    pub versions_per_second: i64,
    pub most_tenants: i64,
    pub tombstone_seconds: i64,
}

#[derive(Clone, Copy, Debug)]
pub struct ClusterTuning {
    pub most: usize,
    pub candidates: i32,
    pub first_choice_delay: f64,
    pub availability_timeout: f64,
    pub restored_at_once: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct Refreshment {
    pub first_rest: f64,
    pub longest_rest: f64,
    pub patience: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct FeedTuning {
    pub most_ranges: usize,
    pub most_places: i32,
    pub least_reply_bytes: i32,
    pub start_grace: f64,
    pub pop_patience: f64,
    pub quiet_batch: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct Knocks {
    pub most: i64,
    pub patience: f64,
}

fn size(number: i64) -> usize {
    number.try_into().unwrap_or_default()
}

fn balancing(knobs: &Knobs) -> Rules {
    Rules {
        first_backoff: knobs.get(&table::LOAD_BALANCE_START_BACKOFF),
        longest_backoff: knobs.get(&table::LOAD_BALANCE_MAX_BACKOFF),
        backoff_growth: knobs.get(&table::LOAD_BALANCE_BACKOFF_RATE),
        instant_second_factor: knobs.get(&table::INSTANT_SECOND_REQUEST_MULTIPLIER),
        second_request_base: knobs.get(&table::BASE_SECOND_REQUEST_TIME),
        factor_growth: knobs.get(&table::SECOND_REQUEST_MULTIPLIER_GROWTH),
        factor_decay: knobs.get(&table::SECOND_REQUEST_MULTIPLIER_DECAY),
        budget_growth: knobs.get(&table::SECOND_REQUEST_BUDGET_GROWTH),
        largest_budget: knobs.get(&table::SECOND_REQUEST_MAX_BUDGET),
        outage_reset: knobs.get(&table::ALTERNATIVES_FAILURE_RESET_TIME),
        outage_skip: knobs.get(&table::ALTERNATIVES_FAILURE_SKIP_DELAY),
        shortest_outage: knobs.get(&table::ALTERNATIVES_FAILURE_MIN_DELAY),
        outage_ratio: knobs.get(&table::ALTERNATIVES_FAILURE_DELAY_RATIO),
        longest_outage: knobs.get(&table::ALTERNATIVES_FAILURE_MAX_DELAY),
        slow_outage_ratio: knobs.get(&table::ALTERNATIVES_FAILURE_SLOW_DELAY_RATIO),
        longest_slow_outage: knobs.get(&table::ALTERNATIVES_FAILURE_SLOW_MAX_DELAY),
        first_future_backoff: knobs.get(&table::FUTURE_VERSION_INITIAL_BACKOFF),
        longest_future_backoff: knobs.get(&table::FUTURE_VERSION_MAX_BACKOFF),
        future_backoff_growth: knobs.get(&table::FUTURE_VERSION_BACKOFF_GROWTH),
        smoothing: knobs.get(&table::QUEUE_MODEL_SMOOTHING_AMOUNT),
        twin_timeout: knobs.get(&table::LOAD_BALANCE_TSS_TIMEOUT),
        shares_interval: knobs.get(&table::BASIC_LOAD_BALANCE_UPDATE_RATE),
        largest_share_change: knobs.get(&table::BASIC_LOAD_BALANCE_MAX_CHANGE),
        largest_share: knobs.get(&table::BASIC_LOAD_BALANCE_MAX_PROB),
        least_requests: knobs.get(&table::BASIC_LOAD_BALANCE_MIN_REQUESTS),
        least_load: knobs.get(&table::BASIC_LOAD_BALANCE_MIN_CPU),
        load_precision: knobs.get(&table::BASIC_LOAD_BALANCE_COMPUTE_PRECISION),
        most_stragglers: knobs.get(&table::MAX_LAGGING_REQUESTS_OUTSTANDING),
        most_bad_members: knobs.get(&table::LOAD_BALANCE_MAX_BAD_OPTIONS),
        distrusts_penalties: knobs.get(&table::LOAD_BALANCE_PENALTY_IS_BAD).into(),
        verifies_twins: knobs
            .get(&table::LOAD_BALANCE_TSS_MISMATCH_VERIFY_SS)
            .into(),
    }
}

impl FeedTuning {
    pub fn unlimited(&self) -> ReplyBuffer {
        ReplyBuffer {
            bytes: -1,
            smallest: self.least_reply_bytes,
        }
    }
}

impl From<&Knobs> for FeedTuning {
    fn from(knobs: &Knobs) -> Self {
        Self {
            most_ranges: size(knobs.get(&table::CHANGE_FEED_CACHE_SIZE)),
            most_places: knobs.get(&table::CHANGE_FEED_LOCATION_LIMIT) as i32,
            least_reply_bytes: knobs.get(&table::CHANGE_FEED_STREAM_MIN_BYTES) as i32,
            start_grace: knobs.get(&table::CHANGE_FEED_START_INTERVAL),
            pop_patience: knobs.get(&table::CHANGE_FEED_POP_TIMEOUT),
            quiet_batch: knobs.get(&table::CHANGE_FEED_EMPTY_BATCH_TIME),
        }
    }
}

impl From<&Knobs> for Tuning {
    fn from(knobs: &Knobs) -> Self {
        let growth = knobs.get(&table::BACKOFF_GROWTH_RATE);
        let first_pause = knobs.get(&table::DEFAULT_BACKOFF);
        let longest_when_constrained = knobs.get(&table::RESOURCE_CONSTRAINED_MAX_BACKOFF);
        Self {
            retry_delay: knobs.get(&table::WRONG_SHARD_SERVER_DELAY),
            conflict_delay: knobs.get(&table::FUTURE_VERSION_RETRY_DELAY),
            version_retry: knobs.get(&table::GRV_ERROR_RETRY_DELAY),
            reply_bytes: knobs.get(&table::REPLY_BYTE_LIMIT) as i32,
            first_pause,
            pauses: Growth {
                factor: growth,
                longest: knobs.get(&table::DEFAULT_MAX_BACKOFF),
                longest_when_constrained,
            },
            proxy_pauses: BackoffPolicy {
                first: first_pause,
                growth,
                longest: longest_when_constrained,
            },
            transaction_size: knobs.get(&table::TRANSACTION_SIZE_LIMIT),
            limits: Limits {
                key: size(knobs.get(&table::KEY_SIZE_LIMIT)),
                system_key: size(knobs.get(&table::SYSTEM_KEY_SIZE_LIMIT)),
                tenant_prefix: TENANT_PREFIX,
                value: size(knobs.get(&table::VALUE_SIZE_LIMIT)),
            },
            batches: BatchPolicy {
                most_requests: size(knobs.get(&table::MAX_BATCH_SIZE)),
                longest: knobs.get(&table::GRV_BATCH_TIMEOUT),
            },
            deadline_interval: knobs.get(&table::TRANSACTION_TIMEOUT_DELAY_INTERVAL),
            most_locations: size(knobs.get(&table::LOCATION_CACHE_EVICTION_SIZE)),
            refreshing: RefreshPolicy {
                grace: knobs.get(&table::LOCATION_CACHE_ENDPOINT_FAILURE_GRACE_PERIOD),
                interval: knobs.get(&table::LOCATION_CACHE_FAILED_ENDPOINT_RETRY_INTERVAL),
            },
            shards_per_range: knobs.get(&table::GET_RANGE_SHARD_LIMIT) as i32,
            shards_at_once: knobs.get(&table::STORAGE_METRICS_SHARD_LIMIT) as i32,
            most_watches: size(knobs.get(&table::DEFAULT_MAX_OUTSTANDING_WATCHES)),
            absolute_most_watches: knobs.get(&table::ABSOLUTE_MAX_WATCHES),
            freshness: Freshness {
                longest_lag: knobs.get(&table::MAX_VERSION_CACHE_LAG),
                longest_silence: knobs.get(&table::MAX_PROXY_CONTACT_LAG),
            },
            throttle_memory: knobs.get(&table::GRV_CACHE_RK_COOLDOWN),
            checkup_interval: knobs.get(&table::AGGREGATE_HEALTH_METRICS_MAX_STALENESS),
            cache: Regard::from(!knobs.get(&table::FORCE_GRV_CACHE_OFF)),
            cache_chance: knobs.get(&table::DEBUG_USE_GRV_CACHE_CHANCE),
            most_tags: size(knobs.get(&table::MAX_TAGS_PER_TRANSACTION)),
            longest_tag: size(knobs.get(&table::MAX_TRANSACTION_TAG_LENGTH)),
            sampled_reads: knobs.get(&table::READ_TAG_SAMPLE_RATE),
            habits: Habits {
                probability: knobs.get(&table::CSI_SAMPLING_PROBABILITY),
                most_kept: knobs.get(&table::CSI_SIZE_LIMIT),
                rest: knobs.get(&table::CSI_STATUS_DELAY),
            },
            overload_rest: knobs.get(&table::WATCH_POLLING_TIME),
            reconnection_delay: knobs.get(&table::COORDINATOR_RECONNECTION_DELAY),
            zones: Regard::from(knobs.get(&table::LOAD_BALANCE_ZONE_ID_LOCALITY_ENABLED) != 0),
            datacenters: Regard::from(knobs.get(&table::LOAD_BALANCE_DC_ID_LOCALITY_ENABLED) != 0),
            balancing: balancing(knobs),
            most_commit_proxies: size(knobs.get(&table::MAX_COMMIT_PROXY_CONNECTIONS)),
            most_version_proxies: size(knobs.get(&table::MAX_GRV_PROXY_CONNECTIONS)),
            middle_shard: knobs.get(&table::INIT_MID_SHARD_BYTES) as f64,
            shard_smoothing: knobs.get(&table::SHARD_STAT_SMOOTH_AMOUNT),
            unfair_share: knobs.get(&table::STORAGE_METRICS_UNFAIR_SPLIT_LIMIT),
            feeds: FeedTuning::from(knobs),
            most_granules: size(knobs.get(&table::BG_TOO_MANY_GRANULES)),
            most_rows: knobs.get(&table::TOO_MANY) as i32,
            map_rows: knobs.get(&table::KRM_GET_RANGE_LIMIT) as i32,
            map_bytes: knobs.get(&table::KRM_GET_RANGE_LIMIT_BYTES) as i32,
            knocks: Knocks {
                most: knobs.get(&table::CLI_CONNECT_PARALLELISM),
                patience: knobs.get(&table::CLI_CONNECT_TIMEOUT),
            },
            throttling: ThrottlePolicy {
                window: knobs.get(&table::TAG_THROTTLE_SMOOTHING_WINDOW),
                recheck_interval: knobs.get(&table::TAG_THROTTLE_RECHECK_INTERVAL),
            },
            tariff: Tariff {
                page: knobs.get(&table::TAG_THROTTLING_PAGE_SIZE) as _,
                writes_per_read: knobs.get(&table::GLOBAL_TAG_THROTTLING_RW_FUNGIBILITY_RATIO),
                sample: knobs.get(&table::COMMIT_SAMPLE_COST) as _,
                partial_shard: knobs.get(&table::INCOMPLETE_SHARD_PLUS) as _,
            },
            usual_roles: Usual {
                commit_proxies: knobs.get(&table::DEFAULT_AUTO_COMMIT_PROXIES) as i32,
                read_version_proxies: knobs.get(&table::DEFAULT_AUTO_GRV_PROXIES) as i32,
                resolvers: knobs.get(&table::DEFAULT_AUTO_RESOLVERS) as i32,
                logs: knobs.get(&table::DEFAULT_AUTO_LOGS) as i32,
                most_read_version_proxies: knobs.get(&table::DEFAULT_MAX_GRV_PROXIES) as i32,
                commit_proxies_for_each_other: knobs.get(&table::DEFAULT_COMMIT_GRV_PROXIES_RATIO)
                    as i32,
            },
            clusters: ClusterTuning {
                most: size(knobs.get(&table::MAX_DATA_CLUSTERS)),
                candidates: knobs.get(&table::METACLUSTER_ASSIGNMENT_CLUSTERS_TO_CHECK) as i32,
                first_choice_delay: knobs.get(&table::METACLUSTER_ASSIGNMENT_FIRST_CHOICE_DELAY),
                availability_timeout: knobs
                    .get(&table::METACLUSTER_ASSIGNMENT_AVAILABILITY_TIMEOUT),
                restored_at_once: size(knobs.get(&table::METACLUSTER_RESTORE_BATCH_SIZE)),
            },
            generation_patience: knobs.get(&table::GET_GENERATION_QUORUM_TIMEOUT),
            answer_patience: knobs.get(&table::GET_KNOB_TIMEOUT),
            commit_patience: knobs.get(&table::COMMIT_QUORUM_TIMEOUT),
            longest_rest: knobs.get(&table::TIMEOUT_RETRY_UPPER_BOUND),
            refreshment: Refreshment {
                first_rest: knobs.get(&table::GLOBAL_CONFIG_REFRESH_BACKOFF),
                longest_rest: knobs.get(&table::GLOBAL_CONFIG_REFRESH_MAX_BACKOFF),
                patience: knobs.get(&table::GLOBAL_CONFIG_REFRESH_TIMEOUT),
            },
            versions_per_second: knobs.get(&table::VERSIONS_PER_SECOND),
            most_tenants: knobs.get(&table::MAX_TENANTS_PER_CLUSTER),
            tombstone_seconds: knobs.get(&table::TENANT_TOMBSTONE_CLEANUP_INTERVAL),
        }
    }
}

impl Default for Tuning {
    fn default() -> Self {
        Self::from(&Knobs::default())
    }
}

impl Tuning {
    pub fn tenant_limits(&self) -> TenantLimits {
        TenantLimits {
            tenants: self.most_tenants,
            tombstone_versions: self.tombstone_seconds * self.versions_per_second,
        }
    }

    pub fn growth(&self, longest: f64) -> Growth {
        Growth {
            longest,
            ..self.pauses
        }
    }

    pub fn wrong_shard_rest(&self) -> Rest {
        Rest {
            seconds: self.retry_delay,
            priority: Priority::DEFAULT_ENDPOINT,
        }
    }

    pub fn watch_rests(&self) -> Rests {
        Rests {
            moved: self.retry_delay,
            overloaded: self.overload_rest,
            repeated: self.conflict_delay,
            priority: Priority::DEFAULT_ENDPOINT,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_setting_changes_what_is_built_from_it() {
        let mut knobs = Knobs::default();
        knobs.turn("transaction_size_limit", "5000000").unwrap();
        knobs.turn("force_grv_cache_off", "true").unwrap();
        knobs.turn("load_balance_max_backoff", "2.5").unwrap();
        let tuning = Tuning::from(&knobs);
        assert_eq!(tuning.transaction_size, 5_000_000);
        assert_eq!(tuning.cache, Regard::Ignored);
        assert_eq!(tuning.balancing.longest_backoff, 2.5);
        assert_eq!(Tuning::default().cache, Regard::Heeded);
    }
}
