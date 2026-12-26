use std::{
    cell::{Cell, RefCell},
    ops::Range,
};

use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_storage_server::moving_updates::{
    Batch, Horizon, Keeping, Loaded, Page, UpdateStore, Updates, deliver, load, start_loading,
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
    updates.next(limit, horizon).unwrap().contents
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

struct Shelf {
    updates: RefCell<Updates<&'static str>>,
    stored: RefCell<Vec<Result<Loaded<&'static str>, Fault>>>,
    reads: Cell<usize>,
}

impl Shelf {
    fn holding(
        updates: Updates<&'static str>,
        stored: Vec<Result<Loaded<&'static str>, Fault>>,
    ) -> Self {
        Self {
            updates: RefCell::new(updates),
            stored: RefCell::new(stored),
            reads: Cell::new(0),
        }
    }

    fn delivered(&self) -> Result<Vec<&'static str>, Fault> {
        deliver(self, 100, LATEST)
    }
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
        self.reads.set(self.reads.get() + 1);
        ready(self.stored.borrow_mut().remove(0)).boxed_local()
    }
    fn start(&self, _: Range<Version>) {}
}

fn loaded(shelf: &Shelf, versions: Range<i64>) -> Result<(), Fault> {
    let versions = Version(versions.start)..Version(versions.end);
    load(shelf, versions).now_or_never().unwrap()
}

#[test]
fn spilled_updates_are_restored_in_order() {
    let partial = Loaded {
        pages: vec![page(1, "a"), page(2, "b")],
        batch: Batch::Partial,
    };
    let last = Loaded {
        pages: vec![page(3, "c"), page(4, "d")],
        batch: Batch::Last,
    };
    let kept = Updates::since(Version(0), Keeping::Spilled);
    let shelf = Shelf::holding(kept, vec![Ok(partial), Ok(last)]);
    start_loading(&shelf, Version(1)..Version(9));
    assert_eq!(shelf.delivered(), Ok(vec![]));
    assert_eq!(loaded(&shelf, 1..9), Ok(()));
    assert_eq!(shelf.delivered(), Ok(vec!["a", "b"]));
    assert_eq!(loaded(&shelf, 3..9), Ok(()));
    assert_eq!(shelf.delivered(), Ok(vec!["c", "d"]));
    assert!(!shelf.updates.borrow().has_next());
    assert_eq!(shelf.reads.get(), 2);
}

#[test]
fn a_failed_restoration_stops_the_delivery() {
    let failure = Err(Fault::genuine(ErrorCode::IO_ERROR));
    let kept = Updates::since(Version(0), Keeping::Spilled);
    let shelf = Shelf::holding(kept, vec![failure]);
    start_loading(&shelf, Version(1)..Version(9));
    assert_eq!(
        loaded(&shelf, 1..9),
        Err(Fault::genuine(ErrorCode::IO_ERROR))
    );
    assert_eq!(
        shelf.delivered(),
        Err(Fault::genuine(ErrorCode::OPERATION_CANCELLED))
    );
}

#[test]
fn nothing_is_restored_from_an_empty_span() {
    let kept = Updates::since(Version(9), Keeping::Spilled);
    let shelf = Shelf::holding(kept, vec![]);
    assert_eq!(loaded(&shelf, 9..9), Ok(()));
    assert!(!shelf.updates.borrow().has_next());
}
