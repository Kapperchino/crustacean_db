#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Limits {
    pub transactions: usize,
    pub desired_bytes: i64,
    pub longest_transaction: i64,
    pub interval_from_idle: f64,
    pub trigger_delay: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Position {
    Anywhere,
    First,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Step {
    Open { wait: f64 },
    Join,
    Replace { wait: f64 },
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Urgency {
    Now,
    Within(f64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fullness {
    Accepting,
    Full,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Load {
    Empty,
    Filled { transactions: usize, bytes: i64 },
}

pub struct Batcher {
    limits: Limits,
    load: Load,
    sent_at: f64,
}

impl Batcher {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            load: Load::Empty,
            sent_at: 0.0,
        }
    }

    pub fn fullness(&self) -> Fullness {
        let (transactions, bytes) = match self.load {
            Load::Empty => (0, 0),
            Load::Filled {
                transactions,
                bytes,
            } => (transactions, bytes),
        };
        match transactions == self.limits.transactions || bytes >= self.limits.desired_bytes {
            true => Fullness::Full,
            false => Fullness::Accepting,
        }
    }

    pub fn receive(&mut self, now: f64, interval: f64, bytes: i64, position: Position) -> Step {
        let alone = Load::Filled {
            transactions: 1,
            bytes,
        };
        let (load, step) = match (self.load, position) {
            (Load::Empty, _) => {
                let wait = self.wait_to_open(now, interval);
                (alone, Step::Open { wait })
            }
            (Load::Filled { bytes: held, .. }, Position::Anywhere)
                if held + bytes > self.limits.longest_transaction =>
            {
                (alone, Step::Replace { wait: interval })
            }
            (Load::Filled { .. }, Position::First) => (alone, Step::Replace { wait: interval }),
            (
                Load::Filled {
                    transactions,
                    bytes: held,
                },
                Position::Anywhere,
            ) => {
                let joined = Load::Filled {
                    transactions: transactions + 1,
                    bytes: held + bytes,
                };
                (joined, Step::Join)
            }
        };
        match step {
            Step::Replace { .. } => self.sent_at = now,
            Step::Open { .. } | Step::Join => {}
        }
        self.load = load;
        step
    }

    pub fn trigger(&self, now: f64) -> Urgency {
        let due = self.sent_at + self.limits.trigger_delay;
        match now > due {
            true => Urgency::Now,
            false => Urgency::Within(due - now),
        }
    }

    pub fn send(&mut self, now: f64) {
        self.load = Load::Empty;
        self.sent_at = now;
    }

    fn wait_to_open(&self, now: f64, interval: f64) -> f64 {
        let idle = now - self.sent_at;
        match idle > interval {
            true => self.limits.interval_from_idle,
            false => interval - idle,
        }
    }
}
