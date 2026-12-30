use crustacean_balancing::rules::Rules;
use crustacean_native_client::{
    admission::Limits,
    batching::BatchPolicy,
    patience::{BackoffPolicy, RefreshPolicy},
    reading::Rest,
    retreat::Growth,
    watching::Rests,
};
use crustacean_runtime::priority::Priority;

pub const NEWEST_API: i32 = 730;
pub const RECONNECTION_DELAY: f64 = 1.0;
pub const REPLY_BYTES: i32 = 80_000;
pub const SHARDS_PER_KEY: i32 = 100;
pub const SHARDS_PER_RANGE: i32 = 2;
pub const MOST_LOCATIONS: usize = 600_000;
pub const EVICTIONS_PER_LOCATION: usize = 100;
pub const RETRY_DELAY: f64 = 0.01;
pub const FIRST_PAUSE: f64 = 0.01;
pub const TRANSACTION_SIZE: i64 = 10_000_000;
pub const MOST_WATCHES: usize = 10_000;
pub const ABSOLUTE_MOST_WATCHES: i64 = 1_000_000;
pub const MOST_TAGS: usize = 5;
pub const LONGEST_TAG: usize = 255;
pub const VERSION_RETRY: f64 = 5.0;
pub const DEADLINE_INTERVAL: f64 = 10.0;

pub const LIMITS: Limits = Limits {
    key: 10_000,
    system_key: 30_000,
    tenant_prefix: 8,
    value: 100_000,
};
pub const BATCHES: BatchPolicy = BatchPolicy {
    most_requests: 1_000,
    longest: 0.005,
};
pub const PROXY_BACKOFF: BackoffPolicy = BackoffPolicy {
    first: 0.01,
    growth: 2.0,
    longest: 30.0,
};
pub const REFRESHING: RefreshPolicy = RefreshPolicy {
    grace: 60.0,
    interval: 60.0,
};
pub const PAUSES: Growth = Growth {
    factor: 2.0,
    longest: 1.0,
    longest_when_constrained: 30.0,
};
pub const WRONG_SHARD_REST: Rest = Rest {
    seconds: RETRY_DELAY,
    priority: Priority::DEFAULT_ENDPOINT,
};
pub const WATCH_RESTS: Rests = Rests {
    moved: RETRY_DELAY,
    overloaded: 1.0,
    repeated: RETRY_DELAY,
    priority: Priority::DEFAULT_ENDPOINT,
};
pub const BALANCING: Rules = Rules {
    first_backoff: 0.01,
    longest_backoff: 5.0,
    backoff_growth: 2.0,
    instant_second_factor: 2.0,
    second_request_base: 0.0005,
    factor_growth: 0.01,
    factor_decay: 0.00025,
    budget_growth: 0.05,
    largest_budget: 100.0,
    outage_reset: 5.0,
    outage_skip: 1.0,
    shortest_outage: 0.05,
    outage_ratio: 0.2,
    longest_outage: 1.0,
    slow_outage_ratio: 0.04,
    longest_slow_outage: 30.0,
    first_future_backoff: 1.0,
    longest_future_backoff: 8.0,
    future_backoff_growth: 2.0,
    smoothing: 2.0,
    twin_timeout: 5.0,
    shares_interval: 10.0,
    largest_share_change: 0.1,
    largest_share: 2.0,
    least_requests: 20.0,
    least_load: 0.05,
    load_precision: 10_000,
    most_stragglers: 100_000,
    most_bad_members: 1,
    distrusts_penalties: 1,
    verifies_twins: 1,
};
