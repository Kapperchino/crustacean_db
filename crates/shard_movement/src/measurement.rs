use std::rc::Rc;

use crustacean_runtime::{fault::Fault, promise::Promised, trigger::Watched};

use crate::{metrics::Metrics, reasons::BROKEN_PROMISE};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Measurement {
    pub metrics: Metrics,
    pub quiet_since: f64,
    pub pieces: i32,
}

pub struct Dial(Watched<Option<Measurement>>);

pub type Gauge = Rc<Dial>;

impl Dial {
    pub fn showing(measurement: Option<Measurement>) -> Gauge {
        Rc::new(Self(Watched::new(measurement)))
    }

    pub fn get(&self) -> Option<Measurement> {
        self.0.get()
    }

    pub fn set(&self, measurement: Measurement) {
        self.0.set(Some(measurement));
    }

    pub fn next_change(&self) -> Promised<()> {
        self.0.next_change()
    }

    pub async fn first_size(self: Rc<Self>) -> Result<i64, Fault> {
        while self.get().is_none() {
            self.next_change().await?;
        }
        Ok(self.get().map_or(0, |measured| measured.metrics.bytes))
    }
}

impl Drop for Dial {
    fn drop(&mut self) {
        self.0.abandon(Fault::genuine(BROKEN_PROMISE));
    }
}
