mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet, VecDeque},
    rc::Rc,
};

use bench::Bench;
use bytes::Bytes;
use crustacean_backup::database::{
    Dialect, Isolation, Privilege, Row, Rows, Selection, Transaction,
};
use crustacean_core::{
    error::ErrorCode, key::KeyRange, selector::KeySelector, tuple, version::Version,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_telemetry::{
    layout::{Layout, Topic, compressed},
    logbook::{Appending, Entry, Manner, Meter, Meters, Page, Signal, Stage, keep},
    rules::{Identity, Recording},
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

type Contents = BTreeMap<Bytes, Bytes>;

const RETRYABLE: Fault = Fault::genuine(ErrorCode::NOT_COMMITTED);

fn done<T: 'static>(outcome: Result<T, Fault>) -> Operation<T> {
    ready(outcome).boxed_local()
}

fn text(content: &'static str) -> Bytes {
    Bytes::from_static(content.as_bytes())
}

#[derive(Default)]
struct State {
    contents: RefCell<Contents>,
    refusals: Cell<usize>,
    recoveries: RefCell<Vec<ErrorCode>>,
    meters: RefCell<Vec<Gauge>>,
    rolls: RefCell<VecDeque<u64>>,
    caught_up: Cell<usize>,
    ready_after: Cell<usize>,
    signals: RefCell<Vec<Signal>>,
    wakes: Cell<usize>,
    stumbles: Cell<usize>,
}

#[derive(Clone, Default)]
struct Office {
    bench: Bench,
    state: Rc<State>,
}

#[derive(Clone)]
struct Draft {
    state: Rc<State>,
    view: Rc<RefCell<Contents>>,
}

impl Transaction for Draft {
    fn claim(&self, privilege: Privilege) -> Result<(), Fault> {
        assert_eq!(privilege, Privilege::SystemKeys);
        Ok(())
    }
    fn get(&self, _key: &[u8]) -> Operation<Option<Bytes>> {
        unreachable!()
    }
    fn property(&self, _key: &[u8]) -> Operation<Option<Bytes>> {
        unreachable!()
    }
    fn glance(&self, _key: &[u8]) -> Operation<Option<Bytes>> {
        unreachable!()
    }
    fn scan(&self, range: &KeyRange, rows: usize) -> Operation<Rows> {
        assert_eq!(rows, 1_000_000);
        let contents = self.state.contents.borrow();
        let found = contents.range(range.begin().clone()..range.end().clone());
        let rows = found.map(|(key, value)| Row {
            key: key.clone(),
            value: value.clone(),
        });
        done(Ok(Rows::Complete(rows.collect())))
    }
    fn select(&self, _selection: &Selection) -> Operation<Rows> {
        unreachable!()
    }
    fn resolve(&self, _selector: &KeySelector, _isolation: Isolation) -> Operation<Bytes> {
        unreachable!()
    }
    fn read_version(&self) -> Operation<Version> {
        unreachable!()
    }
    fn watch(&self, key: &[u8]) -> Operation<()> {
        assert_eq!(key, Layout::new(text("m/")).changed(Topic::Rules));
        pending().boxed_local()
    }
    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        let [key, value] = [key, value].map(Bytes::copy_from_slice);
        self.view.borrow_mut().insert(key, value);
        Ok(())
    }
    fn add(&self, _key: &[u8], _amount: i64) -> Result<(), Fault> {
        unreachable!()
    }
    fn stamp(&self, _key: &[u8], _value: &[u8]) -> Result<(), Fault> {
        unreachable!()
    }
    fn clear(&self, _range: &KeyRange) -> Result<(), Fault> {
        unreachable!()
    }
    fn guard_reads(&self, _range: &KeyRange) -> Result<(), Fault> {
        unreachable!()
    }
    fn guard_writes(&self, _range: &KeyRange) -> Result<(), Fault> {
        unreachable!()
    }
    fn commit(&self) -> Operation<()> {
        let refusals = self.state.refusals.get();
        self.state.refusals.set(refusals.saturating_sub(1));
        done(match refusals {
            0 => {
                let written = self.view.take();
                self.state.contents.borrow_mut().extend(written);
                Ok(())
            }
            _ => Err(RETRYABLE),
        })
    }
    fn committed_version(&self) -> Version {
        unreachable!()
    }
    fn recover(&self, fault: Fault) -> Operation<()> {
        self.view.take();
        self.state.recoveries.borrow_mut().push(fault.code);
        done(match fault {
            RETRYABLE => Ok(()),
            fault => Err(fault),
        })
    }
    fn reset(&self) -> Result<(), Fault> {
        self.view.take();
        Ok(())
    }
    fn renew(&self) -> Result<(), Fault> {
        self.reset()
    }
}

impl Appending for Draft {
    fn append_if_fits(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        let held = self.state.contents.borrow().get(key).cloned();
        self.set(key, &[&held.unwrap_or_default(), value].concat())
    }
}

struct Sheet {
    state: Rc<State>,
    entries: RefCell<Vec<Entry>>,
}

impl Page for Sheet {
    type Transaction = Draft;

    fn unfinished(&self) -> usize {
        self.entries.borrow().len()
    }
    fn resume(&self, _index: usize, _reader: &Draft) -> Operation<()> {
        let stumbles = self.state.stumbles.get();
        self.state.stumbles.set(stumbles.saturating_sub(1));
        done(match stumbles {
            0 => Ok(()),
            _ => Err(RETRYABLE),
        })
    }
    fn entries(&self) -> Vec<Entry> {
        self.entries.borrow().clone()
    }
}

#[derive(Clone)]
struct Gauge {
    name: Bytes,
    recording: Rc<Cell<Recording>>,
    enrolled: Rc<Cell<usize>>,
}

impl Meter for Gauge {
    type Page = Sheet;

    fn identity(&self) -> Identity {
        Identity {
            name: self.name.clone(),
            kind: text("Int64"),
            id: Bytes::new(),
        }
    }
    fn stage(&self) -> Stage {
        match self.recording.get() {
            Recording::Off => Stage::Unused,
            Recording::From(_) => Stage::Recording,
        }
    }
    fn configure(&self, recording: Recording) {
        self.recording.set(recording);
    }
    fn flush(&self, space: &Bytes, address: &Bytes, roll: u64, page: &Sheet) {
        page.entries.borrow_mut().push(Entry {
            key: [space, address, &self.name]
                .map(|part| &part[..])
                .concat()
                .into(),
            value: format!("{roll};").into(),
            manner: Manner::Append,
        });
    }
    fn enroll(&self, space: &Bytes, address: &Bytes) -> Option<Vec<Bytes>> {
        let field = [&space[..], b"field/", address, &self.name].concat();
        match self.enrolled.replace(1) {
            0 => Some(vec![field.into()]),
            _ => None,
        }
    }
}

impl Hosted for Office {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
}

impl Meters for Office {
    type Page = Sheet;
    type Meter = Gauge;

    fn address(&self) -> Option<Bytes> {
        let left = self.state.ready_after.get();
        self.state.ready_after.set(left.saturating_sub(1));
        Some(text("1.2.3.4:5")).filter(|_| left == 0)
    }
    fn opened(&self) -> Operation<()> {
        done(Ok(()))
    }
    fn discard_unbound(&self, _dialect: Dialect) {}
    fn begin(&self, _dialect: Dialect) -> Draft {
        Draft {
            state: self.state.clone(),
            view: Rc::default(),
        }
    }
    fn blank(&self) -> Sheet {
        Sheet {
            state: self.state.clone(),
            entries: RefCell::default(),
        }
    }
    fn meters(&self) -> Vec<Gauge> {
        self.state.meters.borrow().clone()
    }
    fn signal(&self, signal: Signal) -> Operation<()> {
        self.state.signals.borrow_mut().push(signal);
        let wakes = self.state.wakes.get();
        match (signal, wakes) {
            (Signal::Enabled, 1..) => {
                self.state.wakes.set(wakes - 1);
                done(Ok(()))
            }
            _ => pending().boxed_local(),
        }
    }
    fn rolls(&self) -> usize {
        self.state.rolls.borrow().len()
    }
    fn next_roll(&self) -> Option<u64> {
        self.state.rolls.borrow_mut().pop_front()
    }
    fn catch_up(&self) {
        self.state.caught_up.set(self.state.caught_up.get() + 1);
    }
}

impl Office {
    fn with_meters(names: &[&'static str]) -> Self {
        let office = Self::default();
        let meters = names.iter().map(|name| Gauge {
            name: text(name),
            recording: Rc::new(Cell::new(Recording::Off)),
            enrolled: Rc::default(),
        });
        office.state.meters.replace(meters.collect());
        office
    }

    fn put(&self, key: Bytes, value: Bytes) {
        self.state.contents.borrow_mut().insert(key, value);
    }

    fn rule(&self, value: Bytes) {
        let number = tuple::of_integer(1);
        self.put([b"m/\x01Rules\0", &number[..]].concat().into(), value);
    }

    fn keep(&self) -> Option<Result<(), Fault>> {
        keep(self.clone(), text("m/")).now_or_never()
    }

    fn row(&self, key: &'static str) -> Option<Bytes> {
        self.state.contents.borrow().get(key.as_bytes()).cloned()
    }
}

fn reads_only() -> Bytes {
    let words = ["Reads", "", "", ""].map(|word| tuple::bytes(word.as_bytes()));
    [words.concat(), [1, 10].map(tuple::of_integer).concat()]
        .concat()
        .into()
}

#[test]
fn an_empty_prefix_is_refused() {
    let office = Office::default();
    let kept = keep(office.clone(), Bytes::new()).now_or_never();
    assert_eq!(kept, Some(Ok(())));
    assert_eq!(office.bench.told(), ["TDMetricsRefusingEmptyPrefix"]);
}

#[test]
fn covered_meters_are_written() {
    let office = Office::with_meters(&["Reads", "Writes"]);
    office.rule(reads_only());
    office.state.rolls.replace([7, 8].into());
    office.state.ready_after.set(2);
    office.bench.allow_pauses(3);
    assert_eq!(office.keep(), None);
    assert_eq!(office.bench.pauses(), [1.0; 4]);
    let last = u64::MAX;
    let written = format!("7;8;{last};");
    assert_eq!(office.row("m/1.2.3.4:5Reads"), Some(written.into()));
    assert_eq!(office.row("m/1.2.3.4:5Writes"), None);
    assert_eq!(office.state.caught_up.get(), 1);
}

#[test]
fn every_meter_is_enrolled_once() {
    let office = Office::with_meters(&["Reads"]);
    office.state.refusals.set(3);
    assert_eq!(office.keep(), None);
    let layout = Layout::new(text("m/"));
    let [reads] = &office.meters()[..] else {
        unreachable!()
    };
    let expected = BTreeSet::from([
        text("m/field/1.2.3.4:5Reads"),
        layout.kind(&reads.identity()),
        layout.address(b"1.2.3.4:5"),
        layout.changed(Topic::Enumerations),
        layout.changed(Topic::Fields),
    ]);
    let contents = office.state.contents.borrow();
    assert_eq!(contents.keys().cloned().collect::<BTreeSet<_>>(), expected);
    assert!(contents.values().all(|value| *value == compressed(64)));
    let recoveries = office.state.recoveries.borrow();
    assert_eq!(
        recoveries
            .iter()
            .filter(|code| **code == RETRYABLE.code)
            .count(),
        3
    );
}

#[test]
fn unfinished_series_are_tried_again() {
    let office = Office::with_meters(&["Reads"]);
    office.rule(reads_only());
    office.state.stumbles.set(2);
    assert_eq!(office.keep(), None);
    let recoveries = office.state.recoveries.borrow();
    assert_eq!(
        recoveries
            .iter()
            .filter(|code| **code == RETRYABLE.code)
            .count(),
        2
    );
    assert!(office.row("m/1.2.3.4:5Reads").is_some());
}

#[test]
fn idle_meters_wait_to_be_enabled() {
    let office = Office::with_meters(&["Reads"]);
    office.state.wakes.set(2);
    assert_eq!(office.keep(), None);
    assert!(office.bench.pauses().is_empty());
    assert_eq!(office.state.caught_up.get(), 3);
}

#[test]
fn an_unreadable_rule_stops_the_logging() {
    let office = Office::with_meters(&["Reads"]);
    office.state.meters.borrow()[0]
        .recording
        .set(Recording::From(0));
    office.rule(text("\x7f"));
    let refused = Fault::genuine(ErrorCode::INVALID_TUPLE_TYPE);
    assert_eq!(office.keep(), Some(Err(refused)));
    assert_eq!(office.bench.told(), ["TDMetricsStopped"]);
    let recording = office.state.meters.borrow()[0].recording.get();
    assert_eq!(recording, Recording::Off);
}
