use std::collections::VecDeque;

struct Sample {
    time: f64,
    amount: i64,
}

pub struct Rate {
    interval: f64,
    limit: usize,
    since: f64,
    total: i64,
    expired: i64,
    samples: VecDeque<Sample>,
}

impl Rate {
    pub fn new(interval: f64, limit: usize, now: f64) -> Self {
        Self {
            interval,
            limit,
            since: now,
            total: 0,
            expired: 0,
            samples: VecDeque::new(),
        }
    }

    pub fn total(&self) -> i64 {
        self.total
    }

    pub fn add(&mut self, now: f64, amount: i64) {
        self.total += amount;
        self.samples.push_back(Sample { time: now, amount });
        while self.samples.len() > self.limit {
            self.since = self.samples[0].time;
            self.expire();
        }
    }

    pub fn average(&mut self, now: f64) -> f64 {
        let begin = now - self.interval;
        let span = match begin <= self.since {
            true => now - self.since,
            false => {
                while self
                    .samples
                    .front()
                    .is_some_and(|sample| sample.time < begin)
                {
                    self.expire();
                }
                self.interval
            }
        };
        (self.total - self.expired) as f64 / span
    }

    fn expire(&mut self) {
        self.expired += self.samples.pop_front().map_or(0, |sample| sample.amount);
    }
}
