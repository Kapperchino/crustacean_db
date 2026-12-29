use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::Dialect;
use crustacean_exported::exported;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_telemetry::{
    emission::{
        Amount, Attribute, Distribution, Emitter, Exporter, Gauge, Histogram, Ledger, Line, Model,
        Point, Sum,
    },
    logbook::{Entry, Manner, Meter, Meters, Page, Signal, Stage, keep},
    rules::{Identity, Recording},
};

use crate::{
    database::{FlowTransaction, RawTransaction, discard_unbound},
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Copied, Items, collected},
};

type RawMeters = c_void;
type RawMeter = c_void;
type RawPage = c_void;
type RawLine = c_void;

const HOST: FlowHost = FlowHost { id: [0; 2] };

unsafe extern "C-unwind" {
    fn crustacean_telemetry_close(meters: *mut RawMeters);
    fn crustacean_meters_address(meters: *mut RawMeters, address: Collector<Items<u8>>);
    fn crustacean_meters_opened(meters: *mut RawMeters) -> *mut RawOperation;
    fn crustacean_meters_begin(meters: *mut RawMeters, dialect: Dialect) -> *mut RawTransaction;
    fn crustacean_meters_list(meters: *mut RawMeters, listed: Collector<*mut RawMeter>);
    fn crustacean_meters_signal(meters: *mut RawMeters, signal: Signal) -> *mut RawOperation;
    fn crustacean_meters_rolls(meters: *mut RawMeters) -> usize;
    fn crustacean_meters_next_roll(meters: *mut RawMeters, roll: Collector<u64>);
    fn crustacean_meters_catch_up(meters: *mut RawMeters);

    fn crustacean_meter_release(meter: *mut RawMeter);
    fn crustacean_meter_identity(meter: *mut RawMeter) -> RawIdentity;
    fn crustacean_meter_stage(meter: *mut RawMeter) -> Stage;
    fn crustacean_meter_silence(meter: *mut RawMeter);
    fn crustacean_meter_record(meter: *mut RawMeter, least_level: i32);
    fn crustacean_meter_flush(
        meter: *mut RawMeter,
        space: Items<u8>,
        address: Items<u8>,
        roll: u64,
        page: *mut RawPage,
    );
    fn crustacean_meter_enrolled(meter: *mut RawMeter) -> i32;
    fn crustacean_meter_enroll(
        meter: *mut RawMeter,
        space: Items<u8>,
        address: Items<u8>,
        fields: Collector<Items<u8>>,
    );

    fn crustacean_meter_page_open() -> *mut RawPage;
    fn crustacean_meter_page_close(page: *mut RawPage);
    fn crustacean_meter_page_unfinished(page: *mut RawPage) -> usize;
    fn crustacean_meter_page_resume(
        page: *mut RawPage,
        index: usize,
        reader: *mut RawTransaction,
    ) -> *mut RawOperation;
    fn crustacean_meter_page_entries(page: *mut RawPage, entries: Collector<RawEntry>);

    fn crustacean_metric_line_close(line: *mut RawLine);
    fn crustacean_metric_line_model(line: *mut RawLine) -> Model;
    fn crustacean_metric_line_interval() -> f64;
    fn crustacean_metric_line_state(line: *mut RawLine) -> Outcome;
    fn crustacean_metric_line_sums(sums: Collector<RawSeries>);
    fn crustacean_metric_line_gauges(gauges: Collector<RawSeries>);
    fn crustacean_metric_line_histograms(histograms: Collector<RawHistogram>);
    fn crustacean_metric_line_messages(messages: Collector<Items<u8>>);
    fn crustacean_metric_line_send(line: *mut RawLine, packet: Items<u8>) -> i64;
    fn crustacean_metric_line_forget(ledger: Ledger);
}

#[repr(C)]
struct RawIdentity {
    name: Items<u8>,
    kind: Items<u8>,
    id: Items<u8>,
}

#[repr(C)]
struct RawEntry {
    key: Items<u8>,
    value: Items<u8>,
    manner: Manner,
}

impl From<RawEntry> for Entry {
    fn from(entry: RawEntry) -> Self {
        Self {
            key: entry.key.into(),
            value: entry.value.into(),
            manner: entry.manner,
        }
    }
}

#[repr(C)]
struct RawAttribute {
    key: Items<u8>,
    value: Items<u8>,
}

impl From<&RawAttribute> for Attribute {
    fn from(attribute: &RawAttribute) -> Self {
        let [key, value] =
            [&attribute.key, &attribute.value].map(|text| unsafe { text.to_bytes() });
        Self { key, value }
    }
}

#[repr(C)]
struct RawPoint {
    started: f64,
    recorded: f64,
    attributes: Items<RawAttribute>,
    integer: Option<&'static i64>,
    real: f64,
    flags: u8,
}

impl From<&RawPoint> for Point {
    fn from(point: &RawPoint) -> Self {
        Self {
            started: point.started,
            recorded: point.recorded,
            attributes: copied(&point.attributes),
            amount: point.integer.map_or(Amount::Real(point.real), |integer| {
                Amount::Integer(*integer)
            }),
            flags: point.flags,
        }
    }
}

#[repr(C)]
struct RawSeries {
    name: Items<u8>,
    points: Items<RawPoint>,
    aggregation: u8,
    is_monotonic: u8,
}

impl From<RawSeries> for Gauge {
    fn from(series: RawSeries) -> Self {
        Self {
            points: copied(&series.points),
            name: series.name.into(),
        }
    }
}

impl From<RawSeries> for Sum {
    fn from(series: RawSeries) -> Self {
        Self {
            aggregation: series.aggregation,
            is_monotonic: series.is_monotonic != 0,
            gauge: series.into(),
        }
    }
}

#[repr(C)]
struct RawDistribution {
    error_guarantee: f64,
    attributes: Items<RawAttribute>,
    started: f64,
    recorded: f64,
    count: u64,
    sum: f64,
    least: f64,
    most: f64,
    buckets: Items<u32>,
    flags: u8,
}

impl From<&RawDistribution> for Distribution {
    fn from(distribution: &RawDistribution) -> Self {
        Self {
            error_guarantee: distribution.error_guarantee,
            attributes: copied(&distribution.attributes),
            started: distribution.started,
            recorded: distribution.recorded,
            count: distribution.count,
            sum: distribution.sum,
            least: distribution.least,
            most: distribution.most,
            buckets: unsafe { distribution.buckets.to_vec() },
            flags: distribution.flags,
        }
    }
}

#[repr(C)]
struct RawHistogram {
    name: Items<u8>,
    points: Items<RawDistribution>,
    aggregation: u8,
}

impl From<RawHistogram> for Histogram {
    fn from(histogram: RawHistogram) -> Self {
        Self {
            points: copied(&histogram.points),
            name: histogram.name.into(),
            aggregation: histogram.aggregation,
        }
    }
}

fn copied<R, T: for<'a> From<&'a R>>(items: &Items<R>) -> Vec<T> {
    unsafe { items.as_slice() }.iter().map(T::from).collect()
}

fn keys(visit: impl FnOnce(Collector<Items<u8>>)) -> Vec<Bytes> {
    let keys: Vec<Copied> = collected(visit);
    keys.into_iter().map(|Copied(key)| key).collect()
}

struct OpenMeters(*mut RawMeters);

impl Drop for OpenMeters {
    fn drop(&mut self) {
        unsafe { crustacean_telemetry_close(self.0) };
    }
}

#[derive(Clone)]
struct FlowMeters(Rc<OpenMeters>);

impl FlowMeters {
    fn raw(&self) -> *mut RawMeters {
        self.0.0
    }
}

impl Hosted for FlowMeters {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &HOST
    }
}

impl Meters for FlowMeters {
    type Page = FlowPage;
    type Meter = FlowMeter;

    fn address(&self) -> Option<Bytes> {
        keys(|address| unsafe { crustacean_meters_address(self.raw(), address) }).pop()
    }

    fn opened(&self) -> Operation<()> {
        finished(unsafe { crustacean_meters_opened(self.raw()) })
    }

    fn begin(&self, dialect: Dialect) -> FlowTransaction {
        FlowTransaction::received(unsafe { crustacean_meters_begin(self.raw(), dialect) })
    }

    fn begin_untraced(&self, dialect: Dialect) -> FlowTransaction {
        self.begin(dialect).untraced()
    }

    fn discard_unbound(&self, dialect: Dialect) {
        discard_unbound(dialect);
    }

    fn blank(&self) -> FlowPage {
        FlowPage(unsafe { crustacean_meter_page_open() })
    }

    fn meters(&self) -> Vec<FlowMeter> {
        collected(|listed| unsafe { crustacean_meters_list(self.raw(), listed) })
    }

    fn signal(&self, signal: Signal) -> Operation<()> {
        finished(unsafe { crustacean_meters_signal(self.raw(), signal) })
    }

    fn rolls(&self) -> usize {
        unsafe { crustacean_meters_rolls(self.raw()) }
    }

    fn next_roll(&self) -> Option<u64> {
        collected(|roll| unsafe { crustacean_meters_next_roll(self.raw(), roll) }).pop()
    }

    fn catch_up(&self) {
        unsafe { crustacean_meters_catch_up(self.raw()) };
    }
}

struct FlowMeter(*mut RawMeter);

impl From<*mut RawMeter> for FlowMeter {
    fn from(meter: *mut RawMeter) -> Self {
        Self(meter)
    }
}

impl Drop for FlowMeter {
    fn drop(&mut self) {
        unsafe { crustacean_meter_release(self.0) };
    }
}

impl Meter for FlowMeter {
    type Page = FlowPage;

    fn identity(&self) -> Identity {
        let identity = unsafe { crustacean_meter_identity(self.0) };
        Identity {
            name: identity.name.into(),
            kind: identity.kind.into(),
            id: identity.id.into(),
        }
    }

    fn stage(&self) -> Stage {
        unsafe { crustacean_meter_stage(self.0) }
    }

    fn configure(&self, recording: Recording) {
        match recording {
            Recording::Off => unsafe { crustacean_meter_silence(self.0) },
            Recording::From(least_level) => unsafe {
                crustacean_meter_record(self.0, least_level);
            },
        }
    }

    fn flush(&self, space: &Bytes, address: &Bytes, roll: u64, page: &FlowPage) {
        let [space, address] = [space, address].map(|text| Items::from(text.as_ref()));
        unsafe { crustacean_meter_flush(self.0, space, address, roll, page.0) };
    }

    fn enroll(&self, space: &Bytes, address: &Bytes) -> Option<Vec<Bytes>> {
        match unsafe { crustacean_meter_enrolled(self.0) } {
            0 => {
                let [space, address] = [space, address].map(|text| Items::from(text.as_ref()));
                Some(keys(|fields| unsafe {
                    crustacean_meter_enroll(self.0, space, address, fields);
                }))
            }
            _ => None,
        }
    }
}

struct FlowPage(*mut RawPage);

impl Drop for FlowPage {
    fn drop(&mut self) {
        unsafe { crustacean_meter_page_close(self.0) };
    }
}

impl Page for FlowPage {
    type Transaction = FlowTransaction;

    fn unfinished(&self) -> usize {
        unsafe { crustacean_meter_page_unfinished(self.0) }
    }

    fn resume(&self, index: usize, reader: &FlowTransaction) -> Operation<()> {
        finished(unsafe { crustacean_meter_page_resume(self.0, index, reader.raw()) })
    }

    fn entries(&self) -> Vec<Entry> {
        collected(|entries| unsafe { crustacean_meter_page_entries(self.0, entries) })
    }
}

struct OpenLine(*mut RawLine);

impl Drop for OpenLine {
    fn drop(&mut self) {
        unsafe { crustacean_metric_line_close(self.0) };
    }
}

#[derive(Clone)]
struct FlowLine(Rc<OpenLine>);

impl FlowLine {
    fn raw(&self) -> *mut RawLine {
        self.0.0
    }
}

impl Hosted for FlowLine {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &HOST
    }
}

impl Exporter for FlowLine {
    fn model(&self) -> Model {
        unsafe { crustacean_metric_line_model(self.raw()) }
    }

    fn interval(&self) -> f64 {
        unsafe { crustacean_metric_line_interval() }
    }

    fn line(&self) -> Result<Line, Fault> {
        let state = unsafe { crustacean_metric_line_state(self.raw()) }.result()?;
        Ok(match state {
            0 => Line::Closed,
            _ => Line::Open,
        })
    }

    fn sums(&self) -> Vec<Sum> {
        collected(|sums| unsafe { crustacean_metric_line_sums(sums) })
    }

    fn gauges(&self) -> Vec<Gauge> {
        collected(|gauges| unsafe { crustacean_metric_line_gauges(gauges) })
    }

    fn histograms(&self) -> Vec<Histogram> {
        collected(|histograms| unsafe { crustacean_metric_line_histograms(histograms) })
    }

    fn messages(&self) -> Vec<Bytes> {
        keys(|messages| unsafe { crustacean_metric_line_messages(messages) })
    }

    fn send(&self, packet: &[u8]) -> i64 {
        unsafe { crustacean_metric_line_send(self.raw(), packet.into()) }
    }

    fn forget(&self, ledger: Ledger) {
        unsafe { crustacean_metric_line_forget(ledger) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_meters_keep(
    meters: *mut RawMeters,
    space: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    completion.run(keep(FlowMeters(Rc::new(OpenMeters(meters))), space.into()))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_metrics_emit(
    line: *mut RawLine,
    completion: RawCompletion,
) -> u64 {
    completion.run(Emitter::new(FlowLine(Rc::new(OpenLine(line)))).run())
}
