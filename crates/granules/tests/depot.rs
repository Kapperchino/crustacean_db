use std::{cell::RefCell, ops::Range, rc::Rc};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_encryption::{key::DomainId, metadata::Metadata};
use crustacean_granules::depot::{Connection, Draft, Layout, Opener, Placement, Store, Upload};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use futures::{
    FutureExt,
    executor::block_on,
    future::{LocalBoxFuture, ready},
};

type Journal = Rc<RefCell<Vec<String>>>;

#[derive(Clone, Default)]
struct Shelf {
    url: String,
    journal: Journal,
}

#[derive(Clone, Default)]
struct Opening(Journal);

#[derive(Clone)]
struct Fixed(i64);

impl Host for Fixed {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        0.0
    }
    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn pause_about(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
    }
    fn hand_over(&self, _priority: Priority) -> Operation<()> {
        ready(Ok(())).boxed_local()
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
    fn uniform(&self) -> f64 {
        0.0
    }
    fn between(&self, range: Range<i64>) -> i64 {
        assert!(range.contains(&self.0));
        self.0
    }
    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn report(&self, _event: Event) {}
}

impl Shelf {
    fn note(&self, deed: &str, name: &str) -> Operation<()> {
        let entry = format!("{deed} {} {name}", self.url);
        self.journal.borrow_mut().push(entry);
        ready(Ok(())).boxed_local()
    }
}

struct Part(Shelf);

impl Draft for Part {
    fn append(&self, contents: Bytes) -> Operation<()> {
        self.0.note("append", &contents.len().to_string())
    }
    fn finish(&self) -> Operation<()> {
        self.0.note("finish", "")
    }
}

impl Store for Shelf {
    type Draft = Part;

    fn write_whole(&self, name: &str, contents: &Bytes) -> Operation<()> {
        let written = self.note("write", name);
        match contents.len() > 4 {
            true => ready(Err(Fault::genuine(ErrorCode::FILE_TOO_LARGE))).boxed_local(),
            false => written,
        }
    }
    fn create(&self, name: &str) -> Operation<Part> {
        drop(self.note("create", name));
        ready(Ok(Part(self.clone()))).boxed_local()
    }
    fn read(&self, _name: &str, _offset: i64, _length: i64) -> Operation<Bytes> {
        ready(Ok(Bytes::new())).boxed_local()
    }
    fn delete(&self, name: &str) -> Result<Operation<()>, Fault> {
        Ok(self.note("delete", name))
    }
}

impl Opener for Opening {
    type Store = Shelf;

    fn open(&self, url: &[u8], _layout: Layout) -> Result<Shelf, Fault> {
        Ok(Shelf {
            url: String::from_utf8_lossy(url).into_owned(),
            journal: self.0.clone(),
        })
    }
}

fn metadata(base: Option<&'static str>, partitions: &[&'static str], expire_at: f64) -> Metadata {
    Metadata {
        domain: DomainId(1),
        base: base.map(Bytes::from),
        partitions: partitions.iter().map(|it| Bytes::from(*it)).collect(),
        refresh_at: expire_at - 1.0,
        expire_at,
    }
}

fn connection(metadata: &Metadata) -> Result<Connection<Opening>, Fault> {
    Connection::described(Opening::default(), metadata)
}

fn placed(connection: &Connection<Opening>, partition: i64) -> (String, String) {
    let Placement { store, name } = connection.place(&Fixed(partition), "f".into());
    (store.url, name)
}

#[test]
fn a_single_location_keeps_the_name() {
    let single = connection(&metadata(Some("file://a/"), &[], 5.0)).expect("a location");
    assert_eq!(placed(&single, 0), ("file://a/".into(), "f".into()));
    assert!(!single.is_expired(1e9) && !single.needs_refresh(1e9));
    assert!(
        single
            .update(&metadata(Some("file://a/"), &[], 9.0))
            .is_err()
    );
}

#[test]
fn suffixes_go_before_the_name() {
    let suffixed = connection(&metadata(Some("file://a/"), &["x/", "y/"], 5.0)).expect("places");
    assert_eq!(placed(&suffixed, 1), ("file://a/".into(), "y/f".into()));
    assert!(suffixed.needs_refresh(4.0) && !suffixed.is_expired(4.0));
    let moved = metadata(Some("file://a/"), &["x/", "z/"], 9.0);
    assert!(suffixed.update(&moved).is_err());
    let renewed = metadata(Some("file://a/"), &["x/", "y/"], 9.0);
    assert!(suffixed.update(&renewed).is_ok() && !suffixed.is_expired(6.0));
}

#[test]
fn separate_locations_number_the_name() {
    let located = connection(&metadata(None, &["file://a/", "file://b/"], 5.0)).expect("places");
    assert_eq!(placed(&located, 1), ("file://b/".into(), "1/f".into()));
    let store = located.store_of("1/f").expect("a known partition");
    assert_eq!(store.url, "file://b/");
    assert!(located.store_of("2/f").is_err() && located.store_of("f").is_err());
    let renewed = metadata(None, &["file://a/", "file://c/"], 9.0);
    assert!(located.update(&renewed).is_ok() && !located.is_expired(6.0));
    assert_eq!(placed(&located, 1).0, "file://c/");
    assert!(
        located
            .update(&metadata(None, &["file://a/"], 99.0))
            .is_err()
    );
}

#[test]
fn misshapen_descriptions_are_refused() {
    let shapes = [
        metadata(None, &[], 1.0),
        metadata(Some("file://a/"), &["x/"], 1.0),
        metadata(Some("file://a/"), &["file://b/", "x/"], 1.0),
        metadata(None, &["x/", "y/"], 1.0),
    ];
    assert!(shapes.iter().all(|shape| connection(shape).is_err()));
}

#[test]
fn a_file_too_large_for_one_write_goes_in_parts() {
    let write = |bytes: usize, upload| {
        let shelf = Shelf::default();
        let placement = Placement {
            store: shelf.clone(),
            name: "f".into(),
        };
        block_on(placement.write(vec![0; bytes].into(), upload)).expect("a written file");
        let deeds = shelf.journal.borrow().clone();
        deeds
            .iter()
            .filter_map(|deed| deed.split(' ').next().map(str::to_owned))
            .collect::<Vec<_>>()
    };
    assert_eq!(write(3, Upload::Whole), ["write"]);
    assert_eq!(
        write(9, Upload::Whole),
        ["write", "create", "append", "finish"]
    );
    assert_eq!(write(3, Upload::InParts), ["create", "append", "finish"]);
}
