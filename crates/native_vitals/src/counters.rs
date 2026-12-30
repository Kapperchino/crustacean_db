use std::{borrow::Cow, cell::Cell, ffi::CStr, rc::Rc};

use crustacean_event_log::number::general;
use crustacean_runtime::{event::Event, fault::Fault, host::Host, priority::Priority};
use crustacean_wire::uid::Uid;

const INTERVAL: f64 = 5.0;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Course {
    total: i64,
    recent: i64,
    since: f64,
    changed_at: f64,
    rough_since: f64,
    squares: f64,
}

pub struct Counter {
    name: &'static CStr,
    course: Cell<Course>,
}

impl Counter {
    pub fn new(name: &'static CStr) -> Self {
        Self {
            name,
            course: Cell::default(),
        }
    }

    pub fn add(&self, now: f64, amount: i64) {
        let course = self.course.get();
        if amount != 0 {
            let elapsed = now - course.changed_at;
            self.course.set(Course {
                recent: course.recent + amount,
                squares: course.squares + elapsed * elapsed,
                changed_at: now,
                ..course
            });
        }
    }

    pub fn total(&self) -> i64 {
        let course = self.course.get();
        course.total + course.recent
    }

    pub fn start_over(&self, now: f64) {
        let course = self.course.get();
        let changed_at = match course.changed_at == 0.0 {
            true => now,
            false => course.changed_at,
        };
        self.course.set(Course {
            total: course.total + course.recent,
            recent: 0,
            since: now,
            changed_at,
            rough_since: changed_at,
            squares: 0.0,
        });
    }

    pub fn rate(&self, now: f64) -> f64 {
        let course = self.course.get();
        let elapsed = now - course.since;
        match elapsed > 0.0 {
            true => course.recent as f64 / elapsed,
            false => 0.0,
        }
    }

    pub fn roughness(&self) -> f64 {
        let course = self.course.get();
        let stretch = course.changed_at - course.rough_since;
        match stretch == 0.0 {
            true => -1.0,
            false => course.squares / stretch * course.recent as f64 / stretch - 1.0,
        }
    }

    pub fn described(&self, now: f64) -> String {
        let [rate, roughness] = [self.rate(now), self.roughness()].map(general);
        format!("{rate} {roughness} {}", self.total())
    }
}

#[derive(Clone)]
pub struct Ledger {
    pub kind: &'static CStr,
    pub topic: Cow<'static, str>,
    pub id: Uid,
}

pub struct Counters {
    counters: Vec<Counter>,
    logged_at: Cell<f64>,
}

impl Counters {
    pub fn named(names: &[&'static CStr]) -> Self {
        Self {
            counters: names.iter().map(|name| Counter::new(name)).collect(),
            logged_at: Cell::default(),
        }
    }

    pub fn add(&self, now: f64, index: usize, amount: i64) {
        self.counters[index].add(now, amount);
    }

    pub fn rate(&self, now: f64, index: usize) -> f64 {
        self.counters[index].rate(now)
    }

    pub fn total(&self, index: usize) -> i64 {
        self.counters[index].total()
    }

    pub async fn log(
        self: Rc<Self>,
        host: impl Host,
        ledger: Ledger,
        further: impl Fn(Event) -> Event,
    ) -> Result<(), Fault> {
        self.log_every(INTERVAL, host, ledger, further).await
    }

    pub async fn log_every(
        self: Rc<Self>,
        interval: f64,
        host: impl Host,
        ledger: Ledger,
        further: impl Fn(Event) -> Event,
    ) -> Result<(), Fault> {
        host.pause(0.0, Priority::DEFAULT_DELAY).await?;
        self.start_over(host.now());
        loop {
            let id = [ledger.id.first, ledger.id.second];
            let metrics = Event::info(ledger.kind).about(id);
            let metrics = further(self.noted_in(metrics, host.now()));
            let topic = Some(ledger.topic.to_string()).filter(|topic| !topic.is_empty());
            host.report(topic.into_iter().fold(metrics, Event::tracked));
            host.pause(interval, Priority::FLUSH_TRACE).await?;
        }
    }

    fn noted_in(&self, event: Event, now: f64) -> Event {
        let elapsed = now - self.logged_at.get();
        let described = self
            .counters
            .iter()
            .fold(event.detail(c"Elapsed", elapsed), |event, counter| {
                event.detail(counter.name, counter.described(now))
            });
        self.start_over(now);
        described
    }

    fn start_over(&self, now: f64) {
        self.counters
            .iter()
            .for_each(|counter| counter.start_over(now));
        self.logged_at.set(now);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_counter_tells_rate_roughness_and_total() {
        let counter = Counter::new(c"Commits");
        counter.start_over(10.0);
        assert_eq!(counter.described(10.0), "0 -1 0");
        counter.add(11.0, 1);
        counter.add(12.0, 0);
        counter.add(14.0, 3);
        assert_eq!(counter.described(20.0), "0.4 1.5 4");
        counter.start_over(20.0);
        assert_eq!(counter.described(25.0), "0 -1 4");
        counter.add(30.0, 2);
        assert_eq!(counter.described(30.0), "0.2 1 6");
    }
}
