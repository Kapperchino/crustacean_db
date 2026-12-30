use std::{
    cell::{Cell, RefCell},
    ffi::{CStr, CString},
    rc::Rc,
};

use crustacean_core::sketch::Sketch;
use crustacean_runtime::{event::Event, fault::Fault, host::Host, priority::Priority};
use crustacean_wire::uid::Uid;

use crate::counters::Counter;

const ACCURACY: f64 = 0.01;
const SAMPLE_INTERVAL: f64 = 60.0;
const BAND_INTERVAL: f64 = 5.0;

fn topic(id: Uid, name: &CStr) -> String {
    format!("{id}/{}", name.to_string_lossy())
}

pub struct LatencySample {
    name: &'static CStr,
    id: Uid,
    sketch: RefCell<Sketch>,
    since: Cell<f64>,
}

impl LatencySample {
    pub fn new(name: &'static CStr, id: Uid, now: f64) -> Rc<Self> {
        Rc::new(Self {
            name,
            id,
            sketch: RefCell::new(Sketch::accurate_to(ACCURACY)),
            since: Cell::new(now),
        })
    }

    pub fn add(&self, seconds: f64) {
        self.sketch.borrow_mut().add(seconds);
    }

    fn described(&self, now: f64) -> Event {
        let sketch = self.sketch.borrow();
        Event::info(self.name)
            .about([self.id.first, self.id.second])
            .detail(c"Count", sketch.population() as i64)
            .detail(c"Elapsed", now - self.since.get())
            .detail(c"Min", sketch.least())
            .detail(c"Max", sketch.greatest())
            .detail(c"Mean", sketch.mean())
            .detail(c"Median", sketch.mean())
            .detail(c"P25", sketch.percentile(0.25))
            .detail(c"P90", sketch.percentile(0.9))
            .detail(c"P95", sketch.percentile(0.95))
            .detail(c"P99", sketch.percentile(0.99))
            .detail(c"P99.9", sketch.percentile(0.999))
            .tracked(topic(self.id, self.name))
    }

    pub async fn log(self: Rc<Self>, host: impl Host) -> Result<(), Fault> {
        self.log_every(SAMPLE_INTERVAL, host).await
    }

    pub async fn log_every(self: Rc<Self>, interval: f64, host: impl Host) -> Result<(), Fault> {
        loop {
            host.pause(interval, Priority::DEFAULT_DELAY).await?;
            host.report(self.described(host.now()));
            self.sketch.borrow_mut().clear();
            self.since.set(host.now());
        }
    }
}

struct Band {
    limit: f64,
    name: CString,
    counter: Counter,
}

pub struct LatencyBands {
    name: &'static CStr,
    id: Uid,
    bands: Vec<Band>,
    filtered: Counter,
    since: Cell<f64>,
}

impl LatencyBands {
    pub fn new(name: &'static CStr, id: Uid, limits: &[f64], now: f64) -> Rc<Self> {
        let wanted = limits.iter().copied().filter(|limit| *limit > 0.0);
        let mut limits = vec![f64::INFINITY];
        wanted.for_each(|limit| {
            if !limits.contains(&limit) {
                limits.push(limit);
            }
        });
        let bands = limits.into_iter().map(|limit| Band {
            limit,
            name: CString::new(format!("Band{limit:.6}")).unwrap_or_default(),
            counter: Counter::new(c"Band"),
        });
        Rc::new(Self {
            name,
            id,
            bands: bands.collect(),
            filtered: Counter::new(c"Filtered"),
            since: Cell::new(now),
        })
    }

    pub fn add(&self, now: f64, seconds: f64) {
        let wider = self.bands.iter().filter(|band| seconds < band.limit);
        let band = wider.min_by(|one, other| one.limit.total_cmp(&other.limit));
        band.into_iter().for_each(|band| band.counter.add(now, 1));
    }

    pub fn leave_out(&self, now: f64) {
        self.filtered.add(now, 1);
    }

    fn described(&self, now: f64) -> Event {
        let event = Event::info(self.name)
            .about([self.id.first, self.id.second])
            .detail(c"Elapsed", now - self.since.get())
            .detail(c"Filtered", self.filtered.described(now));
        let bands = self.bands.iter();
        bands
            .fold(event, |event, band| {
                event.detail(band.name.clone(), band.counter.described(now))
            })
            .tracked(topic(self.id, self.name))
    }

    fn start_over(&self, now: f64) {
        let bands = self.bands.iter().map(|band| &band.counter);
        bands
            .chain([&self.filtered])
            .for_each(|counter| counter.start_over(now));
        self.since.set(now);
    }

    pub async fn log(self: Rc<Self>, host: impl Host) -> Result<(), Fault> {
        host.pause(0.0, Priority::DEFAULT_DELAY).await?;
        self.start_over(host.now());
        loop {
            host.report(self.described(host.now()));
            self.start_over(host.now());
            host.pause(BAND_INTERVAL, Priority::FLUSH_TRACE).await?;
        }
    }
}
