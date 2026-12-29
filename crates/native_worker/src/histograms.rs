use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ffi::CString,
    rc::{Rc, Weak},
};

use crustacean_runtime::{event::Event, fault::Fault, host::Host, priority::Priority};

const BUCKETS: usize = 32;
const MICROSECONDS: f64 = 1e6;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unit {
    Milliseconds,
    CountUpTo(u32),
}

impl Unit {
    fn name(self) -> &'static str {
        match self {
            Self::Milliseconds => "milliseconds",
            Self::CountUpTo(_) => "count",
        }
    }

    fn limit(self, bucket: usize) -> String {
        match self {
            Self::Milliseconds => {
                let microseconds = 2_u64 << bucket;
                format!(
                    "LessThan{}.{:03}",
                    microseconds / 1_000,
                    microseconds % 1_000
                )
            }
            Self::CountUpTo(most) => {
                let width = f64::from(most) / (BUCKETS - 1) as f64;
                format!("LessThan{}", ((bucket + 1) as f64 * width) as u64)
            }
        }
    }
}

pub struct Histogram {
    group: String,
    operation: String,
    unit: Unit,
    buckets: Cell<[u32; BUCKETS]>,
}

impl Histogram {
    pub fn sample_seconds(&self, seconds: f64) {
        let microseconds = (seconds * MICROSECONDS) as u32;
        self.count(microseconds.checked_ilog2().unwrap_or_default() as usize);
    }

    pub fn sample_count(&self, count: usize) {
        match self.unit {
            Unit::Milliseconds => self.count(0),
            Unit::CountUpTo(most) => {
                let count = f64::from(most).min(count as f64);
                let share = count * (BUCKETS - 1) as f64 / f64::from(most);
                self.count(share as usize);
            }
        }
    }

    fn count(&self, bucket: usize) {
        let mut buckets = self.buckets.get();
        buckets[bucket] += 1;
        self.buckets.set(buckets);
    }

    fn described(&self) -> Option<Event> {
        let buckets = self.buckets.take();
        let filled = buckets.iter().enumerate().filter(|(_, count)| **count > 0);
        let total: u32 = buckets.iter().sum();
        let event = Event::info(c"Histogram")
            .unnamed()
            .detail(c"Group", self.group.clone())
            .detail(c"Op", self.operation.clone())
            .detail(c"Unit", self.unit.name());
        let event = filled.fold(event, |event, (bucket, count)| {
            let limit = CString::new(self.unit.limit(bucket)).unwrap_or_default();
            event.detail(limit, i64::from(*count))
        });
        (total > 0).then(|| event.detail(c"TotalCount", i64::from(total)))
    }
}

#[derive(Default)]
pub struct Histograms(RefCell<BTreeMap<String, Weak<Histogram>>>);

impl Histograms {
    pub fn named(&self, group: &str, operation: &str, unit: Unit) -> Rc<Histogram> {
        let mut known = self.0.borrow_mut();
        let name = format!("{group}:{operation}");
        known.get(&name).and_then(Weak::upgrade).unwrap_or_else(|| {
            let histogram = Rc::new(Histogram {
                group: group.to_owned(),
                operation: operation.to_owned(),
                unit,
                buckets: Cell::default(),
            });
            known.insert(name, Rc::downgrade(&histogram));
            histogram
        })
    }

    pub fn times(&self, group: &str, operation: &str) -> Rc<Histogram> {
        self.named(group, operation, Unit::Milliseconds)
    }

    fn all(&self) -> Vec<Rc<Histogram>> {
        let mut known = self.0.borrow_mut();
        known.retain(|_, histogram| histogram.strong_count() > 0);
        known.values().filter_map(Weak::upgrade).collect()
    }

    pub async fn log(self: Rc<Self>, host: impl Host, interval: f64) -> Result<(), Fault> {
        loop {
            host.pause(interval, Priority::DEFAULT_DELAY).await?;
            let events = self.all();
            let events = events.iter().filter_map(|histogram| histogram.described());
            events.for_each(|event| host.report(event));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn filled(histogram: &Histogram) -> Vec<String> {
        let buckets = histogram.buckets.get();
        let filled = buckets.iter().enumerate().filter(|(_, count)| **count > 0);
        filled
            .map(|(bucket, count)| format!("{}={count}", histogram.unit.limit(bucket)))
            .collect()
    }

    #[test]
    fn times_fall_into_powers_of_two() {
        let histogram = Histograms::default().times("smoke", "times");
        [0.0, 0.000_001_9, 0.000_002_1, 0.000_015, 0.7, 4_400.0]
            .iter()
            .for_each(|seconds| histogram.sample_seconds(*seconds));
        assert_eq!(
            filled(&histogram),
            [
                "LessThan0.002=2",
                "LessThan0.004=1",
                "LessThan0.016=1",
                "LessThan1048.576=1",
                "LessThan4294967.296=1",
            ]
        );
    }

    #[test]
    fn counts_fall_into_even_steps() {
        let histograms = Histograms::default();
        let histogram = histograms.named("Resolver", "QueueDepth", Unit::CountUpTo(31));
        [0, 1, 1, 31, 90]
            .iter()
            .for_each(|count| histogram.sample_count(*count));
        assert_eq!(
            filled(&histogram),
            ["LessThan1=1", "LessThan2=2", "LessThan32=2"]
        );
        assert!(histogram.described().is_some());
        assert!(histogram.described().is_none(), "a report starts over");
    }

    #[test]
    fn a_name_belongs_to_one_histogram_while_it_is_used() {
        let histograms = Histograms::default();
        let first = histograms.times("Resolver", "Latency");
        assert!(Rc::ptr_eq(&first, &histograms.times("Resolver", "Latency")));
        assert_eq!(histograms.all().len(), 1);
        drop(first);
        assert!(histograms.all().is_empty());
    }
}
