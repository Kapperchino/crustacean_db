use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ops::Range,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_storage_server::{
    recollection::{Archive, Identity, Layout, Recollection, Share, Table, recollect},
    sample_recovery::{
        Loaded, Page, SampleStore, SampleVigil, Tuning, recover_sample, watch_recovery,
    },
    scan::Stored,
    shard_assignment::Availability,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending, ready},
};

#[derive(Clone, Copy)]
struct Machine;

impl Host for Machine {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        0.0
    }
    fn priority(&self) -> Priority {
        Priority(0)
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        match seconds > 100.0 {
            true => pending().boxed_local(),
            false => done(),
        }
    }
    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }
    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }
    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }
    fn scrutinizes(&self) -> bool {
        false
    }
    fn uniform(&self) -> f64 {
        0.5
    }
    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn report(&self, _event: Event) {}
}

fn done() -> Operation<()> {
    ready(Ok(())).boxed_local()
}

#[derive(Clone, Debug)]
struct Row(Bytes, Bytes);

impl Stored for Row {
    fn key(&self) -> &[u8] {
        &self.0
    }
    fn value(&self) -> &[u8] {
        &self.1
    }
}

struct Sheet(Vec<Row>);

impl Page for Sheet {
    type Row = Row;
    fn rows(&self) -> &[Row] {
        &self.0
    }
    fn bytes(&self) -> i64 {
        self.0.len() as i64
    }
}

#[derive(Default)]
struct Shelf {
    disk: BTreeMap<Bytes, Bytes>,
    settled: RefCell<Vec<KeyRange>>,
    sample: RefCell<BTreeMap<Bytes, i64>>,
    reads: RefCell<Vec<KeyRange>>,
    pieces: Cell<usize>,
    counted: Cell<usize>,
}

struct Library(Rc<Shelf>);

const ROWS_IN_A_PAGE: usize = 3;
const PIECES: u64 = 4;

impl SampleStore for Library {
    type Host = Machine;
    type Page = Sheet;
    fn host(&self) -> &Machine {
        &Machine
    }
    fn tuning(&self) -> Tuning {
        Tuning {
            page_bytes: ROWS_IN_A_PAGE as i64,
            pieces: PIECES,
            page_pause: 0.0,
            start_pause: 0.0,
        }
    }
    fn read(&self, range: &KeyRange) -> Operation<Sheet> {
        self.0.reads.borrow_mut().push(range.clone());
        let rows = self
            .0
            .disk
            .range(range.begin().clone()..range.end().clone())
            .take(ROWS_IN_A_PAGE)
            .map(|(key, value)| Row(key.clone(), value.clone()))
            .collect();
        ready(Ok(Sheet(rows))).boxed_local()
    }
    fn count(&self, _page: &Sheet) {
        self.0.counted.update(|count| count + 1);
    }
    fn is_settled(&self, key: &[u8]) -> bool {
        let key = Bytes::copy_from_slice(key);
        let settled = self.0.settled.borrow();
        settled.iter().any(|range| range.contains(&key))
    }
    fn restore(&self, key: &[u8], amount: i64) {
        let key = Bytes::copy_from_slice(key);
        assert_eq!(self.0.sample.borrow_mut().insert(key, amount), None);
    }
    fn settle(&self, range: &KeyRange) {
        self.0.settled.borrow_mut().push(range.clone());
    }
    fn report_range(&self, _range: &KeyRange, _loaded: Loaded) {}
    fn announce_outline(&self) {}
    fn admitted(&self) -> Operation<()> {
        done()
    }
    fn report_pieces(&self, pieces: usize) {
        self.0.pieces.set(pieces);
    }
}

fn stored(key: &[u8], amount: i32) -> (Bytes, Bytes) {
    (
        [b"\xff\xffBS/", key].concat().into(),
        i64::from(amount).to_le_bytes().to_vec().into(),
    )
}

fn shelf(count: i32) -> Rc<Shelf> {
    let keys = (0..count).map(|number| format!("key{number:03}"));
    let sample = keys.map(|key| stored(key.as_bytes(), 100));
    let outline = (0..count).step_by(5).map(|number| {
        let key = [&b"\xff\xffBS/"[..], format!("key{number:03}").as_bytes()].concat();
        stored(&key, 500)
    });
    Rc::new(Shelf {
        disk: sample.chain(outline).collect(),
        ..Shelf::default()
    })
}

#[test]
fn every_sampled_key_is_restored_once() {
    let count = 40;
    let shelf = shelf(count);
    let outcome = recover_sample(Library(Rc::clone(&shelf))).now_or_never();
    assert_eq!(outcome, Some(Ok(())));
    let sample = shelf.sample.borrow();
    let expected = (0..count).map(|number| Bytes::from(format!("key{number:03}")));
    assert!(
        expected
            .into_iter()
            .all(|key| sample.get(&key) == Some(&100))
    );
    assert_eq!(sample.len(), count as usize + count as usize / 5);
    assert_eq!(shelf.pieces.get(), 3);
    assert_eq!(shelf.counted.get(), 3);
}

#[test]
fn a_key_settled_before_its_row_is_read_stays_as_it_is() {
    let shelf = shelf(10);
    let cleared = KeyRange::new("key002".into(), "key005".into()).expect("ordered");
    shelf.settled.borrow_mut().push(cleared);
    let outcome = recover_sample(Library(Rc::clone(&shelf))).now_or_never();
    assert_eq!(outcome, Some(Ok(())));
    let sample = shelf.sample.borrow();
    assert!(!sample.contains_key(&b"key002"[..]));
    assert!(!sample.contains_key(&b"key004"[..]));
    assert!(sample.contains_key(&b"key005"[..]));
}

#[test]
fn a_size_that_release_7_3_49_wrote_is_restored() {
    let id = 0x4a83_a0ec_cd22_07a5_8ff1_d61c_49f6_17c3_u128.to_be_bytes();
    let key = [&b"\xff/serverList/"[..], &id].concat();
    let row = (
        [b"\xff\xffBS/", &key[..]].concat().into(),
        Bytes::from_static(b"\xfa\x7d\0\0\0\0\0\0"),
    );
    let shelf = Rc::new(Shelf {
        disk: [row].into(),
        ..Shelf::default()
    });
    let outcome = recover_sample(Library(Rc::clone(&shelf))).now_or_never();
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(shelf.sample.borrow().get(&key[..]), Some(&32250));
}

#[test]
fn an_empty_sample_is_read_as_one_piece() {
    let shelf = Rc::new(Shelf::default());
    let outcome = recover_sample(Library(Rc::clone(&shelf))).now_or_never();
    assert_eq!(outcome, Some(Ok(())));
    assert_eq!(shelf.pieces.get(), 1);
    let reads = shelf.reads.borrow();
    assert_eq!(&reads[1].begin()[..], b"\xff\xffBS/");
    assert_eq!(&reads[1].end()[..], b"\xff\xffBS0");
    let settled = shelf.settled.borrow();
    assert_eq!(&settled[1].end()[..], b"\xff\xff\xff");
}

struct Vigil {
    timed: Rc<Cell<bool>>,
    recovered: Option<ErrorCode>,
    patience: f64,
    slow: Rc<Cell<bool>>,
}

impl SampleVigil for Vigil {
    type Host = Machine;
    fn host(&self) -> &Machine {
        &Machine
    }
    fn recovered(&self) -> Operation<()> {
        self.recovered.map_or_else(
            || pending().boxed_local(),
            |code| ready(Err(Fault::genuine(code))).boxed_local(),
        )
    }
    fn patience(&self) -> f64 {
        self.timed.set(true);
        self.patience
    }
    fn report_slowness(&self) {
        self.slow.set(true);
    }
}

#[test]
fn a_slow_recovery_is_reported_and_a_failed_one_fails() {
    let slow = Rc::new(Cell::new(false));
    let timed = Rc::new(Cell::new(false));
    let vigil = |recovered, patience| Vigil {
        timed: timed.clone(),
        recovered,
        patience,
        slow: Rc::clone(&slow),
    };
    let failure = Some(ErrorCode::IO_ERROR);
    assert_eq!(
        watch_recovery(vigil(failure, 1000.0)).now_or_never(),
        Some(Err(Fault::genuine(ErrorCode::IO_ERROR)))
    );
    assert!(!slow.get());
    assert!(!timed.get());
    assert_eq!(watch_recovery(vigil(None, 1000.0)).now_or_never(), None);
    assert_eq!(
        watch_recovery(vigil(None, 1.0)).now_or_never(),
        Some(Ok(()))
    );
    assert!(slow.get());
}

struct Attic {
    layout: Option<Layout>,
    tables: BTreeMap<u32, Vec<Row>>,
    shares: Vec<Share>,
    marks: RefCell<Vec<(KeyRange, Version)>>,
    log: Rc<RefCell<Vec<String>>>,
}

impl Attic {
    fn new(layout: Option<Layout>, tables: &[(Table, &[(&'static str, &'static str)])]) -> Self {
        let tables = tables.iter().map(|(table, rows)| {
            let prefix: &[u8] = match table {
                Table::Available => b"\xff\xffShardAvailable/",
                Table::Assigned => b"\xff\xffShardAssigned/",
                Table::Shards => b"\xff\xffStorageServerShard/",
                _ => b"",
            };
            let rows = rows
                .iter()
                .map(|(key, value)| Row([prefix, key.as_bytes()].concat().into(), (*value).into()));
            (*table as u32, rows.collect())
        });
        Self {
            layout,
            tables: tables.collect(),
            shares: Vec::new(),
            marks: RefCell::default(),
            log: Rc::default(),
        }
    }

    fn note(&self, entry: String) {
        self.log.borrow_mut().push(entry);
    }

    fn noted(&self, action: &str, range: &KeyRange) {
        self.note(format!(
            "{action} {}..{}",
            range.begin().escape_ascii(),
            range.end().escape_ascii()
        ));
    }
}

impl Archive for Attic {
    type Host = Machine;
    type Row = Row;
    fn host(&self) -> &Machine {
        &Machine
    }
    fn open(&self) {}
    fn facts_read(&self) -> Operation<()> {
        done()
    }
    fn tables_read(&self) -> Operation<()> {
        done()
    }
    fn sample_outlined(&self) -> Operation<()> {
        done()
    }
    fn begin(&self) -> Recollection {
        self.layout
            .map_or(Recollection::Nothing, |_| Recollection::Server)
    }
    fn abandon(&self) {
        self.note("abandon".into());
    }
    fn identify(&self) -> Result<Identity, Fault> {
        self.layout
            .map(|layout| Identity {
                version: Version(7),
                layout,
            })
            .ok_or(Fault::genuine(ErrorCode::WORKER_RECOVERY_FAILED))
    }
    fn rows(&self, table: Table) -> &[Row] {
        self.tables.get(&(table as u32)).map_or(&[], Vec::as_slice)
    }
    fn count(&self, _table: Table) {}
    fn restore(&self, table: Table, row: usize) -> Result<(), Fault> {
        self.note(format!("restore {table:?} {row}"));
        Ok(())
    }
    fn merge_feeds(&self) {}
    fn mark(&self, range: &KeyRange, newest: Version) {
        self.marks.borrow_mut().push((range.clone(), newest));
    }
    fn is_marked(&self, range: &KeyRange, newest: Version) -> bool {
        self.marks
            .borrow()
            .iter()
            .filter(|(marked, _)| marked.intersects(range))
            .all(|(_, version)| *version == newest)
    }
    fn assign(&self, range: &KeyRange, availability: Availability) -> Result<(), Fault> {
        self.noted(&format!("{availability:?}"), range);
        Ok(())
    }
    fn marked(&self, newest: Version) -> Vec<KeyRange> {
        self.marks
            .borrow()
            .iter()
            .filter(|(_, version)| *version == newest)
            .map(|(range, _)| range.clone())
            .collect()
    }
    fn erase(&self, range: &KeyRange) -> Result<(), Fault> {
        self.noted("erase", range);
        Ok(())
    }
    fn validate(&self) -> Result<(), Fault> {
        self.note("validate".into());
        Ok(())
    }
    fn admit_sample(&self) {
        self.note("admit".into());
    }
    fn begin_shards(&self) {}
    fn share(&self, row: usize, _range: &KeyRange) -> Result<Share, Fault> {
        Ok(self.shares[row])
    }
    fn place_share(&self) -> Result<(), Fault> {
        self.note("place".into());
        Ok(())
    }
    fn check_readable(&self, range: &KeyRange) -> Result<(), Fault> {
        self.noted("readable", range);
        Ok(())
    }
    fn renew(&self, range: &KeyRange) -> Result<(), Fault> {
        self.noted("renew", range);
        Ok(())
    }
    fn check_available(&self, range: &KeyRange, availability: Availability) -> Result<(), Fault> {
        self.noted(&format!("check {availability:?}"), range);
        Ok(())
    }
    fn check_assigned(&self, range: &KeyRange, availability: Availability) -> Result<(), Fault> {
        self.noted(&format!("expect {availability:?}"), range);
        Ok(())
    }
    fn finish_shards(&self) -> Result<(), Fault> {
        Ok(())
    }
}

fn recollected(attic: Attic) -> (Option<Result<Recollection, ErrorCode>>, Vec<String>) {
    let log = Rc::clone(&attic.log);
    let outcome = recollect(attic).now_or_never();
    (
        outcome.map(|outcome| outcome.map_err(|fault| fault.code)),
        log.take(),
    )
}

#[test]
fn a_store_without_a_format_is_abandoned() {
    assert_eq!(
        recollected(Attic::new(None, &[])),
        (Some(Ok(Recollection::Nothing)), vec!["abandon".to_owned()])
    );
}

#[test]
fn assigned_ranges_are_taken_and_ranges_without_data_are_erased() {
    let attic = Attic::new(
        Some(Layout::Ranges),
        &[
            (Table::Available, &[("", "0"), ("b", "1"), ("d", "0")]),
            (Table::Assigned, &[("", "0"), ("b", "1")]),
            (Table::Feeds, &[("one", "")]),
        ],
    );
    assert_eq!(
        recollected(attic),
        (
            Some(Ok(Recollection::Server)),
            [
                "Absent ..b",
                "Present b..\\xff\\xff",
                "restore Feeds 0",
                "erase ..b",
                "erase d..\\xff\\xff",
                "validate",
                "admit",
            ]
            .map(str::to_owned)
            .to_vec()
        )
    );
}

#[test]
fn data_in_a_range_of_another_server_is_a_fault() {
    let attic = Attic::new(
        Some(Layout::Ranges),
        &[
            (Table::Available, &[("", "1")]),
            (Table::Assigned, &[("", "0")]),
        ],
    );
    let (outcome, _) = recollected(attic);
    assert!(matches!(outcome, Some(Err(_))));
}

#[test]
fn physical_shards_keep_their_state_and_arriving_ones_start_over() {
    let mut attic = Attic::new(
        Some(Layout::PhysicalShards),
        &[
            (Table::Available, &[("", "0"), ("b", "1"), ("c", "0")]),
            (Table::Assigned, &[("", "0"), ("b", "1")]),
            (Table::Shards, &[("", ""), ("b", ""), ("c", ""), ("d", "")]),
            (Table::Moves, &[("move", "")]),
        ],
    );
    attic.shares = vec![Share::None, Share::Whole, Share::Arriving, Share::Partial];
    assert_eq!(
        recollected(attic),
        (
            Some(Ok(Recollection::Server)),
            [
                "restore Moves 0",
                "place",
                "readable b..c",
                "place",
                "renew c..d",
                "place",
                "check Absent ..b",
                "check Present b..c",
                "check Absent c..\\xff\\xff",
                "expect Absent ..b",
                "expect Present b..\\xff\\xff",
                "validate",
                "admit",
            ]
            .map(str::to_owned)
            .to_vec()
        )
    );
}
