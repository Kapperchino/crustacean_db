use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
};

use crate::{
    limits::{Bounds, Limits, Traffic, Watch},
    measurement::{Gauge, Measurement},
    metrics::Metrics,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reading {
    Measured(Metrics),
    Fragmented(i32),
}

pub trait Meter: Host {
    fn limits(&self) -> &Limits;
    fn read(&self, keys: &KeyRange, bounds: &Bounds, pieces: i32) -> Operation<Reading>;
}

pub struct Survey<'a, M: Meter> {
    meter: &'a M,
    keys: &'a KeyRange,
    gauge: &'a Gauge,
    traffic: Traffic,
    quiet_since: f64,
    pieces: i32,
}

impl<'a, M: Meter> Survey<'a, M> {
    pub fn new(meter: &'a M, keys: &'a KeyRange, gauge: &'a Gauge) -> Self {
        let known = gauge.get();
        Self {
            meter,
            keys,
            gauge,
            traffic: known.map_or(Traffic::Normal, |known| {
                meter.limits().traffic(&known.metrics)
            }),
            quiet_since: known.map_or_else(|| meter.now(), |known| known.quiet_since),
            pieces: known.map_or(1, |known| known.pieces),
        }
    }

    pub fn watch(&self) -> Watch {
        let known = self.gauge.get().map(|known| known.metrics);
        self.meter.limits().watch(known, self.traffic)
    }

    pub async fn next(&mut self, bounds: &Bounds) -> Result<Measurement, Fault> {
        let mut reading = self.meter.read(self.keys, bounds, self.pieces).await?;
        while let Reading::Fragmented(pieces) = reading {
            self.pieces = pieces;
            self.gauge
                .get()
                .into_iter()
                .for_each(|known| self.gauge.set(Measurement { pieces, ..known }));
            reading = self.meter.read(self.keys, bounds, self.pieces).await?;
        }
        let metrics = match reading {
            Reading::Measured(metrics) => metrics,
            Reading::Fragmented(_) => Metrics::default(),
        };
        let traffic = self.meter.limits().traffic(&metrics);
        if traffic == Traffic::Low && self.traffic != Traffic::Low {
            self.quiet_since = self.meter.now();
        }
        self.traffic = traffic;
        Ok(Measurement {
            metrics,
            quiet_since: self.quiet_since,
            pieces: self.pieces,
        })
    }
}
