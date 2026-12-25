use crustacean_core::version::Version;

#[derive(Clone, Copy, Debug)]
pub struct Drift {
    pub fraction: f64,
    pub limit: i64,
}

impl Drift {
    fn allowed(self, step: i64) -> i64 {
        ((step as f64 * self.fraction) as i64).min(self.limit)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Reading {
    pub time: f64,
    pub epoch: Version,
}

#[derive(Clone, Copy, Debug)]
pub struct Pace {
    pub per_second: i64,
    pub longest_step: i64,
    pub drift: Drift,
}

impl Pace {
    pub fn step(&self, elapsed: f64) -> i64 {
        ((self.per_second as f64 * elapsed) as i64)
            .min(self.longest_step)
            .max(1)
    }

    pub fn steer(&self, current: Version, step: i64, reading: Reading) -> Version {
        let expected = reading
            .time
            .mul_add(self.per_second as f64, -(reading.epoch.0 as f64))
            as i64;
        let usual = current.0 + step;
        let slack = self.drift.allowed(step);
        Version(expected.clamp(usual - slack, usual + slack))
    }
}
