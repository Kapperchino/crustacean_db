#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Rules {
    pub first_backoff: f64,
    pub longest_backoff: f64,
    pub backoff_growth: f64,
    pub instant_second_factor: f64,
    pub second_request_base: f64,
    pub factor_growth: f64,
    pub factor_decay: f64,
    pub budget_growth: f64,
    pub largest_budget: f64,
    pub outage_reset: f64,
    pub outage_skip: f64,
    pub shortest_outage: f64,
    pub outage_ratio: f64,
    pub longest_outage: f64,
    pub slow_outage_ratio: f64,
    pub longest_slow_outage: f64,
    pub first_future_backoff: f64,
    pub longest_future_backoff: f64,
    pub future_backoff_growth: f64,
    pub smoothing: f64,
    pub twin_timeout: f64,
    pub shares_interval: f64,
    pub largest_share_change: f64,
    pub largest_share: f64,
    pub least_requests: f64,
    pub least_load: f64,
    pub load_precision: i64,
    pub most_stragglers: i64,
    pub most_bad_members: i64,
    pub distrusts_penalties: i32,
    pub verifies_twins: i32,
}

impl Rules {
    pub fn next_backoff(&self, backoff: f64) -> f64 {
        (backoff * self.backoff_growth)
            .max(self.first_backoff)
            .min(self.longest_backoff)
    }
}
