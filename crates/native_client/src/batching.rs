#[derive(Clone, Copy, Debug, PartialEq)]
pub struct BatchPolicy {
    pub most_requests: usize,
    pub longest: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Filling {
    Full,
    Open,
}

impl BatchPolicy {
    pub fn filling(&self, requests: usize) -> Filling {
        match requests == self.most_requests {
            true => Filling::Full,
            false => Filling::Open,
        }
    }

    pub fn wait_after(&self, wait: f64, latency: f64) -> f64 {
        let target = latency * 0.5;
        0.1f64.mul_add(target, 0.9 * wait).min(self.longest)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Strain {
    Exempt,
    Never,
    Last(f64),
}

impl Strain {
    pub fn at(time: f64) -> Self {
        match time == 0.0 {
            true => Self::Never,
            false => Self::Last(time),
        }
    }

    pub fn has_cooled_down(&self, cooldown: f64, now: f64) -> bool {
        match self {
            Self::Exempt | Self::Never => true,
            Self::Last(time) => now - time > cooldown,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct KnownVersion {
    pub version: i64,
    pub confirmed: f64,
}

impl KnownVersion {
    pub fn is_fresh(&self, longest_lag: f64, now: f64) -> bool {
        now - self.confirmed <= longest_lag && self.version != 0
    }

    pub fn learn(&mut self, version: i64, asked: f64) {
        let is_newer = version >= self.version;
        *self = Self {
            version: self.version.max(version),
            confirmed: match is_newer && asked > self.confirmed {
                true => asked,
                false => self.confirmed,
            },
        };
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Freshness {
    pub longest_lag: f64,
    pub longest_silence: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Contact {
    pub confirmed: f64,
    pub contacted: f64,
    pub delay: f64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Upkeep {
    Renew,
    Rest(f64),
}

const SHORTEST_REST: f64 = 0.001;

impl Freshness {
    pub fn upkeep(&self, contact: &Contact, now: f64) -> Upkeep {
        let lag = now - contact.confirmed;
        let silence = now - contact.contacted;
        let bearable = self.longest_lag - contact.delay;
        match lag >= bearable || silence > self.longest_silence {
            true => Upkeep::Renew,
            false => Upkeep::Rest(
                (self.longest_silence - silence)
                    .min(bearable - lag)
                    .max(SHORTEST_REST),
            ),
        }
    }
}
