use std::collections::VecDeque;

#[derive(Clone, Copy, Debug)]
pub struct Span {
    pub seconds: f64,
    pub buckets: usize,
}

pub struct RecentRequests {
    seconds: f64,
    interval: f64,
    begin: f64,
    total: i64,
    buckets: VecDeque<i64>,
}

impl RecentRequests {
    pub fn starting_at(now: f64, span: Span) -> Self {
        Self {
            seconds: span.seconds,
            interval: span.seconds / span.buckets as f64,
            begin: now,
            total: 0,
            buckets: vec![0; span.buckets].into(),
        }
    }

    pub fn add(&mut self, now: f64, transactions: i64) {
        self.advance(now);
        self.total += transactions;
        if let Some(latest) = self.buckets.back_mut() {
            *latest += transactions;
        }
    }

    pub fn rate(&mut self, now: f64) -> i64 {
        self.advance(now);
        (self.total as f64 / (self.seconds - (self.begin + self.interval - now))) as i64
    }

    fn advance(&mut self, now: f64) {
        while now - self.begin > self.interval {
            self.begin += self.interval;
            self.total -= self.buckets.pop_front().unwrap_or_default();
            self.buckets.push_back(0);
        }
    }
}
