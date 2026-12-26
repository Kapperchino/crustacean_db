mod bench;

use std::{cell::RefCell, rc::Rc};

use bench::Bench;
use bytes::Bytes;
use crustacean_runtime::{fault::Fault, host::Hosted};
use crustacean_telemetry::emission::{
    Amount, Attribute, Distribution, Emitter, Exporter, Gauge, Histogram, LONGEST_PACKET, Ledger,
    Line, Model, Point, Sum,
};
use futures::FutureExt;

#[derive(Clone)]
struct Outlet {
    bench: Bench,
    model: Model,
    line: Line,
    sums: Vec<Sum>,
    gauges: Vec<Gauge>,
    histograms: Vec<Histogram>,
    messages: Vec<Bytes>,
    sent: Rc<RefCell<Vec<Vec<u8>>>>,
    forgotten: Rc<RefCell<Vec<Ledger>>>,
}

impl Outlet {
    fn new(model: Model) -> Self {
        Self {
            bench: Bench::default(),
            model,
            line: Line::Open,
            sums: Vec::new(),
            gauges: Vec::new(),
            histograms: Vec::new(),
            messages: Vec::new(),
            sent: Rc::default(),
            forgotten: Rc::default(),
        }
    }

    fn emit(&self) -> Vec<Vec<u8>> {
        Emitter::new(self.clone()).emit();
        self.sent.take()
    }
}

impl Hosted for Outlet {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Exporter for Outlet {
    fn model(&self) -> Model {
        self.model
    }
    fn interval(&self) -> f64 {
        30.0
    }
    fn line(&self) -> Result<Line, Fault> {
        Ok(self.line)
    }
    fn sums(&self) -> Vec<Sum> {
        self.sums.clone()
    }
    fn gauges(&self) -> Vec<Gauge> {
        self.gauges.clone()
    }
    fn histograms(&self) -> Vec<Histogram> {
        self.histograms.clone()
    }
    fn messages(&self) -> Vec<Bytes> {
        self.messages.clone()
    }
    fn send(&self, packet: &[u8]) -> i64 {
        self.sent.borrow_mut().push(packet.to_vec());
        61
    }
    fn forget(&self, ledger: Ledger) {
        self.forgotten.borrow_mut().push(ledger);
    }
}

fn text(content: &'static str) -> Bytes {
    Bytes::from_static(content.as_bytes())
}

fn gauge(name: impl Into<Bytes>, amount: Amount) -> Gauge {
    let attribute = Attribute {
        key: text("k"),
        value: text("vv"),
    };
    let point = Point {
        started: -1.0,
        recorded: 2.0,
        attributes: vec![attribute],
        amount,
        flags: 0,
    };
    Gauge {
        name: name.into(),
        points: vec![point],
    }
}

fn sum(length: usize) -> Sum {
    Sum {
        gauge: gauge("s".repeat(length), Amount::Integer(-2)),
        aggregation: 2,
        is_monotonic: true,
    }
}

#[test]
fn gauges_share_one_packet() {
    let mut outlet = Outlet::new(Model::Otlp);
    outlet.gauges = vec![
        gauge("g", Amount::Real(1.0)),
        gauge("h", Amount::Integer(1)),
    ];
    let started = [&[0xcb], &(-1.0f64).to_be_bytes()[..]].concat();
    let recorded = [&[0xcb], &2.0f64.to_be_bytes()[..]].concat();
    let start = [&[0x91][..], &started, &recorded, b"\x91\xa1k\xa2vv"].concat();
    let real = [&b"\xa1g"[..], &start, &[0xcb], &1.0f64.to_be_bytes()].concat();
    let integer = [&b"\xa1h"[..], &start, &[0xd3], &1i64.to_be_bytes()].concat();
    let body = [&[0x92][..], &real, &[0xcc, 0], &integer, &[0xcc, 0]].concat();
    let expected = [&[0xc9, 0, 0, 0, body.len() as u8, 0][..], &body].concat();
    assert_eq!(outlet.emit(), [expected]);
    let forgotten = [Ledger::Histograms, Ledger::Gauges];
    assert_eq!(*outlet.forgotten.borrow(), forgotten);
    assert_eq!(outlet.bench.told(), ["MetricsGaugeUdpErrno Errno=61"]);
}

#[test]
fn histograms_travel_alone() {
    let mut outlet = Outlet::new(Model::Otlp);
    let distribution = Distribution {
        error_guarantee: 0.5,
        attributes: Vec::new(),
        started: 0.0,
        recorded: 0.0,
        count: 17,
        sum: 0.0,
        least: 0.0,
        most: 0.0,
        buckets: vec![3; 17],
        flags: 0,
    };
    let histogram = Histogram {
        name: text("h"),
        points: vec![distribution],
        aggregation: 1,
    };
    outlet.histograms = vec![histogram.clone(), histogram];
    let sent = outlet.emit();
    assert_eq!(sent.len(), 2);
    let zero = &[0xcb, 0, 0, 0, 0, 0, 0, 0, 0][..];
    let buckets = [0xce, 0, 0, 0, 3].repeat(17);
    let body = [
        &b"\x91\xa1h\x91\xcb"[..],
        &0.5f64.to_be_bytes(),
        &[0x90],
        zero,
        zero,
        &[0xcf, 0, 0, 0, 0, 0, 0, 0, 17],
        zero,
        zero,
        zero,
        &[0xdc, 0, 17],
        &buckets,
        &[0xcc, 0, 0xcc, 1],
    ]
    .concat();
    let expected = [&[0xc9, 0, 0, 0, body.len() as u8, 2][..], &body].concat();
    assert_eq!(sent[1], expected);
}

#[test]
fn sums_are_sent_once_a_batch_is_full() {
    let mut outlet = Outlet::new(Model::Otlp);
    outlet.sums = vec![sum(20); 3];
    assert!(outlet.emit().is_empty());
    assert_eq!(outlet.forgotten.take(), [Ledger::Histograms]);
    outlet.sums = [vec![sum(200); 192], vec![sum(3); 5]].concat();
    let sent = outlet.emit();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0][5..9], [1, 0xdc, 0, 192]);
    assert_eq!(sent[0][9..12], [0xd9, 200, b's']);
    assert_eq!(sent[0][sent[0].len() - 3..], [0xcc, 2, 0xc3]);
    assert_eq!(
        *outlet.forgotten.borrow(),
        [Ledger::Sums, Ledger::Histograms]
    );
    let told = outlet.bench.told();
    assert_eq!(told.len(), 7);
    assert_eq!(told[0], "MsgpackResizedBuffer OldSize=1024 NewSize=2048");
    assert_eq!(told[6], "MetricsSumUdpErrno Errno=61");
}

#[test]
fn messages_are_joined_by_lines() {
    let mut outlet = Outlet::new(Model::Statsd);
    assert!(outlet.emit().is_empty());
    outlet.messages = vec![text("a:1|c"), text("b:2|g")];
    assert_eq!(outlet.emit(), [b"a:1|c\nb:2|g\n"]);
    outlet.messages = [LONGEST_PACKET - 4, 1, 0]
        .map(|length| Bytes::from("x".repeat(length)))
        .into();
    let lengths: Vec<usize> = outlet.emit().iter().map(Vec::len).collect();
    assert_eq!(lengths, [0, LONGEST_PACKET - 1]);
}

#[test]
fn nothing_is_sent_while_the_line_is_closed() {
    let mut outlet = Outlet::new(Model::Statsd);
    outlet.messages = vec![text("a")];
    outlet.line = Line::Closed;
    outlet.bench.allow_pauses(2);
    assert!(Emitter::new(outlet.clone()).run().now_or_never().is_none());
    assert!(outlet.sent.borrow().is_empty());
    outlet.line = Line::Open;
    outlet.bench.allow_pauses(2);
    assert!(Emitter::new(outlet.clone()).run().now_or_never().is_none());
    assert_eq!(outlet.sent.borrow().len(), 3);
    assert_eq!(outlet.bench.pauses(), [30.0; 6]);
}
