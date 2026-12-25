use crustacean_runtime::{host::Host, priority::Priority, promise::Promised};

use crate::jobs::Job;

struct Wait {
    since: f64,
    over: Job,
}

pub struct Patience<H: Host> {
    host: H,
    length: f64,
    wait: Option<Wait>,
}

impl<H: Host> Patience<H> {
    pub fn new(host: H, length: f64, since: Option<f64>) -> Self {
        let mut patience = Self {
            host,
            length,
            wait: None,
        };
        patience.wait = since.map(|since| {
            let remaining = (length + since - patience.host.now()).max(0.0);
            patience.waiting(since, remaining)
        });
        patience
    }

    pub fn insist(&mut self, since: f64) -> Promised<()> {
        let known = self.wait.take().filter(|wait| wait.since == since);
        let wait = known.unwrap_or_else(|| {
            let ahead = (since - self.host.now()).max(0.0);
            self.waiting(since, self.length + ahead)
        });
        let over = wait.over.outcome();
        self.wait = Some(wait);
        over
    }

    pub fn relent(&mut self) {
        self.wait = None;
    }

    pub fn is_over(&self) -> bool {
        self.wait
            .as_ref()
            .is_some_and(|wait| !wait.over.is_running())
    }

    fn waiting(&self, since: f64, seconds: f64) -> Wait {
        let pause = self
            .host
            .pause_about(seconds, Priority::DATA_DISTRIBUTION_LOW);
        Wait {
            since,
            over: Job::start(pause),
        }
    }
}
