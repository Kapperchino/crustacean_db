use std::mem::take;

use bytes::Bytes;
use crustacean_runtime::{
    event::{Event, Reporter},
    fault::Fault,
    host::{Host, Hosted},
    priority::Priority,
};

use crate::packing::{Packable, extension};

pub const LONGEST_PACKET: usize = 65535;
const FULLEST_BATCH: usize = LONGEST_PACKET * 3 / 4;
const POINT_ESTIMATE: usize = 51;
const FIRST_CAPACITY: usize = 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attribute {
    pub key: Bytes,
    pub value: Bytes,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Amount {
    Integer(i64),
    Real(f64),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Point {
    pub started: f64,
    pub recorded: f64,
    pub attributes: Vec<Attribute>,
    pub amount: Amount,
    pub flags: u8,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Gauge {
    pub name: Bytes,
    pub points: Vec<Point>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Sum {
    pub gauge: Gauge,
    pub aggregation: u8,
    pub is_monotonic: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Distribution {
    pub error_guarantee: f64,
    pub attributes: Vec<Attribute>,
    pub started: f64,
    pub recorded: f64,
    pub count: u64,
    pub sum: f64,
    pub least: f64,
    pub most: f64,
    pub buckets: Vec<u32>,
    pub flags: u8,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Histogram {
    pub name: Bytes,
    pub points: Vec<Distribution>,
    pub aggregation: u8,
}

impl Packable for Attribute {
    fn pack(&self, packet: &mut Vec<u8>) {
        self.key.pack(packet);
        self.value.pack(packet);
    }
}

impl Packable for Amount {
    fn pack(&self, packet: &mut Vec<u8>) {
        match self {
            Self::Integer(number) => number.pack(packet),
            Self::Real(number) => number.pack(packet),
        }
    }
}

impl Packable for Point {
    fn pack(&self, packet: &mut Vec<u8>) {
        self.started.pack(packet);
        self.recorded.pack(packet);
        self.attributes.pack(packet);
        self.amount.pack(packet);
        self.flags.pack(packet);
    }
}

impl Packable for Gauge {
    fn pack(&self, packet: &mut Vec<u8>) {
        self.name.pack(packet);
        self.points.pack(packet);
    }
}

impl Sum {
    fn estimate(&self) -> usize {
        self.gauge.name.len() + 4 + self.gauge.points.len() * POINT_ESTIMATE + 2
    }
}

impl Packable for Sum {
    fn pack(&self, packet: &mut Vec<u8>) {
        self.gauge.pack(packet);
        self.aggregation.pack(packet);
        self.is_monotonic.pack(packet);
    }
}

impl Packable for Distribution {
    fn pack(&self, packet: &mut Vec<u8>) {
        self.error_guarantee.pack(packet);
        self.attributes.pack(packet);
        self.started.pack(packet);
        self.recorded.pack(packet);
        self.count.pack(packet);
        self.sum.pack(packet);
        self.least.pack(packet);
        self.most.pack(packet);
        self.buckets.pack(packet);
        self.flags.pack(packet);
    }
}

impl Packable for Histogram {
    fn pack(&self, packet: &mut Vec<u8>) {
        self.name.pack(packet);
        self.points.pack(packet);
        self.aggregation.pack(packet);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Ledger {
    Gauges,
    Sums,
    Histograms,
    Messages,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Model {
    Statsd,
    Otlp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Line {
    Closed,
    Open,
}

pub trait Exporter: Hosted {
    fn model(&self) -> Model;
    fn interval(&self) -> f64;
    fn line(&self) -> Result<Line, Fault>;
    fn sums(&self) -> Vec<Sum>;
    fn gauges(&self) -> Vec<Gauge>;
    fn histograms(&self) -> Vec<Histogram>;
    fn messages(&self) -> Vec<Bytes>;
    fn send(&self, packet: &[u8]) -> i64;
    fn forget(&self, ledger: Ledger);
}

#[derive(Default)]
struct Batches {
    full: Vec<Vec<Sum>>,
    current: Vec<Sum>,
    bytes: usize,
}

impl Batches {
    fn with(mut self, sum: Sum) -> Self {
        match self.bytes < FULLEST_BATCH {
            true => {
                self.bytes += sum.estimate();
                self.current.push(sum);
            }
            false => {
                self.full.push(take(&mut self.current));
                self.bytes = 0;
            }
        }
        self
    }
}

#[derive(Default)]
struct Lines {
    interrupted: Vec<Vec<u8>>,
    current: Vec<u8>,
}

impl Lines {
    fn with(mut self, message: Bytes) -> Self {
        match self.current.len() + message.len() + 1 < LONGEST_PACKET {
            true => self.current.extend([&message, &b"\n"[..]].concat()),
            false => self.interrupted.push(Vec::new()),
        }
        self
    }

    fn packets(self) -> impl Iterator<Item = Vec<u8>> {
        let rest = Some(self.current).filter(|rest| !rest.is_empty());
        self.interrupted.into_iter().chain(rest)
    }
}

pub struct Emitter<X> {
    exporter: X,
    capacity: usize,
}

impl<X: Exporter> Emitter<X> {
    pub fn new(exporter: X) -> Self {
        Self {
            exporter,
            capacity: FIRST_CAPACITY,
        }
    }

    pub async fn run(mut self) -> Result<(), Fault> {
        loop {
            match self.exporter.line()? {
                Line::Open => self.emit(),
                Line::Closed => {}
            }
            let interval = self.exporter.interval();
            let host = self.exporter.host();
            host.pause(interval, Priority::DEFAULT_DELAY).await?;
        }
    }

    pub fn emit(&mut self) {
        match self.exporter.model() {
            Model::Statsd => self.emit_messages(),
            Model::Otlp => {
                self.emit_sums();
                self.emit_histograms();
                self.emit_gauges();
            }
        }
    }

    fn emit_messages(&self) {
        let messages = self.exporter.messages().into_iter();
        messages
            .fold(Lines::default(), Lines::with)
            .packets()
            .for_each(|packet| {
                self.exporter.send(&packet);
            });
        self.exporter.forget(Ledger::Messages);
    }

    fn emit_sums(&mut self) {
        let sums = self.exporter.sums().into_iter();
        let batches = sums.fold(Batches::default(), Batches::with).full;
        batches.iter().for_each(|batch| {
            self.send(Ledger::Sums, Event::info(c"MetricsSumUdpErrno"), batch);
        });
        match batches.is_empty() {
            true => {}
            false => self.exporter.forget(Ledger::Sums),
        }
    }

    fn emit_histograms(&mut self) {
        self.exporter.histograms().iter().for_each(|histogram| {
            let event = Event::info(c"MetricsHistUdpErrno");
            self.send(Ledger::Histograms, event, std::slice::from_ref(histogram));
        });
        self.exporter.forget(Ledger::Histograms);
    }

    fn emit_gauges(&mut self) {
        let gauges = self.exporter.gauges();
        match gauges.is_empty() {
            true => {}
            false => {
                let event = Event::info(c"MetricsGaugeUdpErrno");
                self.send(Ledger::Gauges, event, &gauges);
                self.exporter.forget(Ledger::Gauges);
            }
        }
    }

    fn send<T: Packable>(&mut self, ledger: Ledger, event: Event, items: &[T]) {
        let packet = extension(ledger as u8, items);
        self.make_room(packet.len());
        let refusal = self.exporter.send(&packet);
        let host = self.exporter.host();
        host.report(event.detail(c"Errno", refusal));
    }

    fn make_room(&mut self, length: usize) {
        while self.capacity < length {
            let grown = self.capacity * 2;
            self.exporter.host().report(
                Event::info(c"MsgpackResizedBuffer")
                    .by(Reporter::Nobody)
                    .detail(c"OldSize", self.capacity)
                    .detail(c"NewSize", grown),
            );
            self.capacity = grown;
        }
    }
}
