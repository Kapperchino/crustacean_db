use std::cell::Cell;

pub fn lesser<T: PartialOrd>(first: T, second: T) -> T {
    match second < first {
        true => second,
        false => first,
    }
}

pub fn greater<T: PartialOrd>(first: T, second: T) -> T {
    match first < second {
        true => second,
        false => first,
    }
}

fn weight(elapsed: f64, folding_time: f64) -> f64 {
    1.0 - (-elapsed / folding_time).exp()
}

#[derive(Clone, Debug, PartialEq)]
#[repr(C)]
pub struct Smoother {
    folding_time: f64,
    total: f64,
    time: Cell<f64>,
    estimate: Cell<f64>,
}

impl Smoother {
    pub fn new(folding_time: f64) -> Self {
        Self {
            folding_time,
            total: 0.0,
            time: Cell::new(0.0),
            estimate: Cell::new(0.0),
        }
    }

    pub fn reset(&mut self, total: f64) {
        *self = Self {
            total,
            estimate: Cell::new(total),
            ..Self::new(self.folding_time)
        };
    }

    pub fn set_total(&mut self, total: f64, now: f64) {
        self.add(total - self.total, now);
    }

    pub fn add(&mut self, delta: f64, now: f64) {
        self.advance(now);
        self.total += delta;
    }

    pub fn estimate(&self, now: f64) -> f64 {
        self.advance(now);
        self.estimate.get()
    }

    pub fn forecast(&self, now: f64) -> f64 {
        self.clone().estimate(now)
    }

    pub fn rate(&self, now: f64) -> f64 {
        self.advance(now);
        (self.total - self.estimate.get()) / self.folding_time
    }

    fn advance(&self, now: f64) {
        let elapsed = now - self.time.get();
        if elapsed != 0.0 {
            let estimate = self.estimate.get();
            let distance = self.total - estimate;
            let advanced = distance.mul_add(weight(elapsed, self.folding_time), estimate);
            self.time.set(now);
            self.estimate.set(advanced);
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Trend {
    level_folding_time: f64,
    rate_folding_time: f64,
    total: f64,
    estimate: f64,
    rate: f64,
    time: f64,
}

impl Trend {
    pub fn new(level_folding_time: f64, rate_folding_time: f64) -> Self {
        Self {
            level_folding_time,
            rate_folding_time,
            total: 0.0,
            estimate: 0.0,
            rate: 0.0,
            time: 0.0,
        }
    }

    pub fn add(&mut self, delta: f64, now: f64) {
        if now - self.time != 0.0 {
            let (estimate, rate) = (self.estimate(now), self.rate(now));
            self.estimate = estimate;
            self.rate = rate;
            self.time = now;
        }
        self.total += delta;
    }

    pub fn estimate(&self, now: f64) -> f64 {
        let elapsed = now - self.time;
        let alpha = weight(elapsed, self.level_folding_time);
        let projected = elapsed.mul_add(self.rate, self.estimate);
        alpha.mul_add(self.total, (1.0 - alpha) * projected)
    }

    pub fn rate(&self, now: f64) -> f64 {
        let elapsed = now - self.time;
        match elapsed == 0.0 {
            true => self.rate,
            false => {
                let recent = (self.estimate(now) - self.estimate) / elapsed;
                let beta = weight(elapsed, self.rate_folding_time);
                beta.mul_add(recent, (1.0 - beta) * self.rate)
            }
        }
    }
}
