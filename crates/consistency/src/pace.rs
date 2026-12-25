use crustacean_runtime::fault::Fault;

const PATIENCE: f64 = 1.1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Quota {
    pub ceiling: i64,
    pub target_interval: i64,
    pub previous_bytes: i64,
}

impl Quota {
    pub fn rate(self) -> Result<i64, Fault> {
        let rate = match self.previous_bytes {
            0 => self.ceiling,
            bytes => {
                let steady = (bytes as f32 / self.target_interval as f32).ceil() as i64;
                self.ceiling.min(steady)
            }
        };
        (0..=self.ceiling)
            .contains(&rate)
            .then_some(rate)
            .ok_or_else(|| Fault::violated("the rate lies between zero and its ceiling"))
    }
}

#[derive(Clone, Debug)]
pub struct Budget {
    rate: i64,
    left: i64,
    replenished_at: f64,
}

impl Budget {
    pub fn new(rate: i64, now: f64) -> Self {
        Self {
            rate,
            left: 0,
            replenished_at: now,
        }
    }

    pub fn spend(&mut self, bytes: i64, now: f64) -> Option<f64> {
        let earned = (self.rate as f64 * (now - self.replenished_at)) as i64;
        self.replenished_at = now;
        let saved = self.left.saturating_add(earned.max(0)).min(self.rate);
        self.left = saved.saturating_sub(bytes);
        (self.left < 0).then(|| -(self.left as f64) / self.rate as f64)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Urgency {
    #[default]
    Steady,
    CatchingUp,
}

#[derive(Clone, Debug)]
pub enum Pace {
    Unlimited,
    Limited(Limit),
}

#[derive(Clone, Debug)]
pub struct Limit {
    quota: Quota,
    budget: Budget,
    started_at: f64,
    urgency: Urgency,
}

impl Pace {
    pub fn new(quota: Quota, now: f64) -> Result<Self, Fault> {
        let rate = quota.rate()?;
        let urgency = match rate == quota.ceiling {
            true => Urgency::CatchingUp,
            false => Urgency::Steady,
        };
        Ok(match rate {
            0 => Self::Unlimited,
            _ => Self::Limited(Limit {
                quota,
                budget: Budget::new(rate, now),
                started_at: now,
                urgency,
            }),
        })
    }

    pub fn rate(&self) -> Option<i64> {
        match self {
            Self::Unlimited => None,
            Self::Limited(limit) => Some(limit.budget.rate),
        }
    }

    pub fn spend(&mut self, bytes: i64, now: f64) -> Option<f64> {
        match self {
            Self::Unlimited => None,
            Self::Limited(limit) => limit.budget.spend(bytes, now),
        }
    }

    pub fn hurry_when_late(&mut self, now: f64) -> Option<i64> {
        match self {
            Self::Limited(limit) if limit.is_late(now) => {
                limit.budget = Budget::new(limit.quota.ceiling, now);
                limit.started_at = now;
                limit.urgency = Urgency::CatchingUp;
                Some(limit.quota.ceiling)
            }
            Self::Unlimited | Self::Limited(_) => None,
        }
    }
}

impl Limit {
    fn is_late(&self, now: f64) -> bool {
        let allowed = PATIENCE * self.quota.target_interval as f64;
        self.urgency == Urgency::Steady && now - self.started_at > allowed
    }
}
