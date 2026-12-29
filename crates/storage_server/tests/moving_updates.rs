use std::{cell::RefCell, ops::Range, rc::Rc};

use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::Promise,
};
use crustacean_storage_server::moving_updates::{
    Backlog, Batch, Horizon, Keeping, Loaded, Page, UpdateStore, Updates,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, ready},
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

const LATEST: Horizon = Horizon {
    latest: Version(100),
    durable: Version(0),
};

fn page(version: i64, contents: &'static str) -> Page<&'static str> {
    Page {
        version: Version(version),
        payload: 10,
        mutations: 1,
        contents,
    }
}

fn filled(delivered: i64, versions: &[(i64, &'static str)]) -> Updates<&'static str> {
    let mut updates = Updates::since(Version(delivered), Keeping::InMemory);
    versions.iter().for_each(|(version, contents)| {
        updates
            .admit(Version(*version), || *contents)
            .into_iter()
            .count();
        updates.grow(10);
    });
    updates
}

fn contents(updates: &mut Updates<&'static str>, limit: usize, durable: i64) -> Vec<&'static str> {
    let horizon = Horizon {
        durable: Version(durable),
        ..LATEST
    };
    let pages = updates.next(limit, horizon).unwrap().pages;
    pages.into_iter().map(|page| page.contents).collect()
}

#[test]
fn updates_in_memory_are_delivered_once_and_within_the_limit() {
    let mut updates = filled(0, &[(1, "a"), (2, "b"), (3, "c")]);
    assert_eq!(contents(&mut updates, 10, 1), ["a", "b"]);
    assert!(updates.has_next());
    assert_eq!(updates.recent().copied().collect::<Vec<_>>(), ["b", "c"]);
    assert_eq!(contents(&mut updates, 10, 1), ["c"]);
    assert!(!updates.has_next());
}

#[test]
fn delivered_and_abandoned_updates_are_not_admitted() {
    let mut updates = filled(5, &[]);
    assert_eq!(updates.admit(Version(5), || "old"), None);
    assert_eq!(updates.admit(Version(6), || "new"), Some(&"new"));
    assert_eq!(updates.admit(Version(6), || "other"), Some(&"new"));
    updates.abandon();
    assert_eq!(updates.admit(Version(7), || "late"), None);
    assert!(contents(&mut updates, 10, 0).is_empty());
}

#[test]
fn only_durable_updates_over_the_limit_are_spilled() {
    let mut updates = filled(0, &[(1, "a"), (2, "b"), (3, "c")]);
    assert!(updates.spill(30, Version(3)).is_none());
    assert!(updates.spill(15, Version(1)).is_some());
    assert!(updates.spill(15, Version(1)).is_none());
    assert!(updates.has_next());
    let delivery = updates.next(10, LATEST).unwrap();
    assert_eq!(delivery.missing, Some(Version(1)..Version(2)));
}

type Reading = Promise<Loaded<&'static str>>;

struct Shelf {
    updates: RefCell<Updates<&'static str>>,
    reads: Rc<RefCell<Vec<Reading>>>,
}

impl UpdateStore for Shelf {
    type Host = Machine;
    type Contents = &'static str;

    fn host(&self) -> &Machine {
        &Machine
    }
    fn updates(&self) -> &RefCell<Updates<&'static str>> {
        &self.updates
    }
    fn severity(&self) -> Severity {
        Severity::Info
    }
    fn keys(&self, _: &Range<Version>) -> KeyRange {
        KeyRange::everything()
    }
    fn read(&self, _: &KeyRange) -> Operation<Loaded<&'static str>> {
        let reading = Reading::default();
        let read = reading.promised();
        self.reads.borrow_mut().push(reading);
        read.boxed_local()
    }
}

struct Archive {
    backlog: Backlog<Shelf>,
    reads: Rc<RefCell<Vec<Reading>>>,
}

impl Archive {
    fn since(delivered: i64) -> Self {
        let reads = Rc::<RefCell<Vec<Reading>>>::default();
        let updates = Updates::since(Version(delivered), Keeping::Spilled);
        Self {
            backlog: Backlog::new(Shelf {
                updates: RefCell::new(updates),
                reads: reads.clone(),
            }),
            reads,
        }
    }

    fn load(&self, versions: Range<i64>) {
        self.backlog
            .load(Version(versions.start)..Version(versions.end));
    }

    fn answer(&self, loaded: Result<Loaded<&'static str>, Fault>) {
        let reading = self.reads.borrow_mut().remove(0);
        reading.settle(loaded);
    }

    fn delivered(&self) -> Result<Vec<&'static str>, Fault> {
        let pages = self.backlog.deliver(100, LATEST)?;
        Ok(pages.into_iter().map(|page| page.contents).collect())
    }

    fn has_next(&self) -> bool {
        self.backlog.updates().borrow().has_next()
    }
}

#[test]
fn spilled_updates_are_restored_in_order() {
    let archive = Archive::since(0);
    archive.load(1..9);
    assert_eq!(archive.delivered(), Ok(vec![]));
    archive.answer(Ok(Loaded {
        pages: vec![page(1, "a"), page(2, "b")],
        batch: Batch::Partial,
    }));
    assert_eq!(archive.delivered(), Ok(vec!["a", "b"]));
    assert_eq!(archive.reads.borrow().len(), 1);
    archive.answer(Ok(Loaded {
        pages: vec![page(3, "c"), page(4, "d")],
        batch: Batch::Last,
    }));
    assert_eq!(archive.delivered(), Ok(vec!["c", "d"]));
    assert!(!archive.has_next());
    assert!(archive.reads.borrow().is_empty());
}

#[test]
fn a_failed_restoration_stops_the_delivery() {
    let archive = Archive::since(0);
    archive.load(1..9);
    archive.answer(Err(Fault::genuine(ErrorCode::IO_ERROR)));
    assert_eq!(
        archive.delivered(),
        Err(Fault::genuine(ErrorCode::OPERATION_CANCELLED))
    );
}

#[test]
fn nothing_is_restored_from_an_empty_span() {
    let archive = Archive::since(9);
    archive.load(9..9);
    assert!(!archive.has_next());
    assert!(archive.reads.borrow().is_empty());
}

#[test]
fn an_abandoned_archive_stops_reading() {
    let archive = Archive::since(0);
    archive.load(1..9);
    let Archive { backlog, reads } = archive;
    drop(backlog);
    let reading = reads.borrow_mut().remove(0);
    assert_eq!(Rc::strong_count(&reads), 1);
    reading.settle(Err(Fault::genuine(ErrorCode::IO_ERROR)));
}
