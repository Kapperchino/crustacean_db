mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use bench::{Bench, Rig, Setup, frame, packet};
use bytes::Bytes;
use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log::{
    generation::Generation,
    pull::{Arrival, Cursor, Knowledge, Pull, Source},
};
use crustacean_runtime::{fault::Fault, host::Operation, tasks::TaskId, trigger::Trigger};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const STEPS: usize = 300;
const TAG: Tag = Tag {
    locality: Locality(0),
    id: 0,
};

struct Dice(u32);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        (self.0 >> 12) as usize % sides
    }
}

#[derive(Default)]
struct Feed {
    entries: RefCell<BTreeMap<Version, Bytes>>,
    latest: Cell<Version>,
    grown: Trigger,
    changed: Trigger,
    fresh: Cell<bool>,
    begins: RefCell<Vec<Version>>,
    broken: Cell<Option<Fault>>,
}

impl Feed {
    fn add(&self, version: i64) {
        let messages = packet(&[frame(&[TAG], &version.to_le_bytes())]);
        self.entries
            .borrow_mut()
            .insert(Version(version), messages.bytes().clone());
        self.idle_until(version);
    }

    fn idle_until(&self, version: i64) {
        self.latest.set(Version(version));
        self.grown.fire();
    }

    fn change(&self) {
        self.fresh.set(true);
        self.changed.fire();
    }

    fn since(&self, version: Version) -> Option<Version> {
        let entries = self.entries.borrow();
        entries.range(version..).next().map(|(found, _)| *found)
    }
}

struct FeedCursor {
    feed: Rc<Feed>,
    position: Rc<Cell<Version>>,
    known: Rc<Cell<Version>>,
}

impl Cursor for FeedCursor {
    fn more(&self) -> Operation<()> {
        let (feed, known) = (self.feed.clone(), self.known.clone());
        async move {
            while feed.latest.get() <= known.get() {
                feed.grown.next().await?;
            }
            known.set(feed.latest.get());
            Ok(())
        }
        .boxed_local()
    }

    fn next_arrival(&self) -> Result<Option<Arrival>, Fault> {
        let arrival = self
            .feed
            .since(self.position.get())
            .filter(|version| *version <= self.known.get())
            .map(|version| {
                self.position.set(version.next());
                Arrival {
                    version,
                    messages: self.feed.entries.borrow()[&version].clone(),
                }
            });
        self.feed.broken.get().map_or(Ok(arrival), Err)
    }

    fn version(&self) -> Version {
        let end = self.known.get().next();
        self.feed
            .since(self.position.get())
            .map_or(end, |version| version.min(end))
    }

    fn popped(&self) -> Version {
        Version(self.known.get().0 - 10)
    }

    fn least_known_committed(&self) -> Version {
        Version(self.known.get().0 - 20)
    }
}

struct FeedSource(Rc<Feed>);

impl Source for FeedSource {
    fn changed(&self) -> Operation<()> {
        match self.0.fresh.get() {
            true => ready(Ok(())).boxed_local(),
            false => self.0.changed.next().boxed_local(),
        }
    }

    fn peek(
        &self,
        begin: Version,
        _end: Option<Version>,
    ) -> Result<Option<Box<dyn Cursor>>, Fault> {
        self.0.fresh.set(false);
        self.0.begins.borrow_mut().push(begin);
        Ok(Some(Box::new(FeedCursor {
            feed: self.0.clone(),
            position: Rc::new(Cell::new(begin)),
            known: Rc::new(Cell::new(begin.previous())),
        })))
    }
}

struct Span {
    begin: i64,
    end: Option<i64>,
}

struct Stage {
    rig: Rig,
    feed: Rc<Feed>,
    outcome: Rc<Cell<Option<Result<(), Fault>>>>,
}

fn open(span: Span, knowledge: Knowledge, hard_limit: i64) -> Stage {
    let rig = Rig::new(Setup {
        hard_limit,
        ..Setup::default()
    });
    rig.era.marks.locality.set(Locality(0));
    let feed = Rc::new(Feed::default());
    feed.change();
    let outcome = Rc::new(Cell::new(None));
    let pull = Pull {
        generation: rig.era.clone(),
        source: Box::new(FeedSource(feed.clone())),
        begin: Version(span.begin),
        end: span.end.map(Version),
        knowledge,
    };
    let finished = outcome.clone();
    TaskId::detach(
        pull.run()
            .map(move |result| finished.set(Some(result)))
            .boxed_local(),
    );
    Stage { rig, feed, outcome }
}

fn held(era: &Generation<Bench>) -> Vec<i64> {
    let log = era.messages.tag(TAG);
    let after = |version| log.as_ref().and_then(|log| log.group_after(version));
    std::iter::successors(after(Version(0)), |group| after(group.version))
        .map(|group| group.version.0)
        .collect()
}

const ENDLESS: Span = Span {
    begin: 1,
    end: None,
};

#[test]
fn arrivals_and_idle_versions_are_both_logged() {
    let stage = open(ENDLESS, Knowledge::Untold, 1 << 30);
    let era = &stage.rig.era;
    stage.feed.add(5);
    assert_eq!(era.version.get(), Version(5));
    stage.feed.idle_until(9);
    assert_eq!(era.version.get(), Version(9));
    assert_eq!(held(era), [5]);
    assert!(era.entry(Version(5)).is_some() && era.entry(Version(9)).is_some());
    assert_eq!(era.marks.known_committed.get(), Version(0));
    assert_eq!(stage.outcome.get(), None);
}

#[test]
fn a_bounded_pull_ends_at_its_last_version() {
    let span = Span {
        begin: 1,
        end: Some(7),
    };
    let stage = open(span, Knowledge::Untold, 1 << 30);
    let era = &stage.rig.era;
    stage.feed.add(5);
    assert_eq!(stage.outcome.get(), None);
    stage.feed.add(9);
    assert_eq!(stage.outcome.get(), Some(Ok(())));
    assert_eq!(era.version.get(), Version(5));
    let exact = open(
        Span {
            begin: 1,
            end: Some(7),
        },
        Knowledge::Untold,
        1 << 30,
    );
    exact.feed.add(7);
    assert_eq!(exact.outcome.get(), Some(Ok(())));
    assert_eq!(held(&exact.rig.era), [7]);
}

#[test]
fn a_stopped_log_takes_nothing_more() {
    let stage = open(ENDLESS, Knowledge::FromPops, 1 << 30);
    let era = &stage.rig.era;
    stage.feed.add(50);
    era.stopped.settle(Ok(()));
    stage.feed.add(60);
    assert_eq!(stage.outcome.get(), Some(Ok(())));
    assert_eq!(era.version.get(), Version(50));
    assert_eq!(era.marks.known_committed.get(), Version(40));
    assert_eq!(era.marks.least_known_committed.get(), Version(30));
}

#[test]
fn a_terminated_log_writes_nothing_more() {
    let stage = open(ENDLESS, Knowledge::Untold, 1 << 30);
    stage.rig.era.shared.terminated.set(true);
    stage.feed.add(5);
    assert_eq!(stage.outcome.get(), Some(Ok(())));
    assert_eq!(stage.rig.era.version.get(), Version(0));
    assert!(stage.rig.tape.contents.borrow().is_empty());
}

#[test]
fn a_full_log_waits_before_taking_more() {
    let stage = open(ENDLESS, Knowledge::Untold, 1);
    let (era, host) = (&stage.rig.era, &stage.rig.era.host);
    stage.feed.add(5);
    stage.feed.add(8);
    assert_eq!(era.version.get(), Version(5));
    era.settle(era.shared.bytes.outstanding());
    host.advance(1.0);
    assert_eq!(era.version.get(), Version(8));
}

#[test]
fn a_new_log_system_is_read_from_the_next_missing_version() {
    let stage = open(ENDLESS, Knowledge::Untold, 1 << 30);
    stage.feed.add(5);
    stage.feed.change();
    stage.rig.era.host.advance(11.0);
    stage.feed.add(8);
    assert_eq!(*stage.feed.begins.borrow(), [Version(1), Version(6)]);
    assert_eq!(held(&stage.rig.era), [5, 8]);
}

#[test]
fn a_broken_cursor_ends_the_pull_with_its_fault() {
    let stage = open(ENDLESS, Knowledge::Untold, 1 << 30);
    stage.feed.add(5);
    stage.feed.broken.set(Some(Fault::INTERNAL));
    stage.feed.add(6);
    assert_eq!(stage.outcome.get(), Some(Err(Fault::INTERNAL)));
    assert_eq!(stage.rig.era.version.get(), Version(5));
}

#[test]
fn whatever_the_feed_does_every_version_is_logged_once() {
    (1..30).for_each(|seed| {
        let mut dice = Dice(seed);
        let stage = open(ENDLESS, Knowledge::Untold, 500);
        let era = &stage.rig.era;
        let mut latest = 0;
        (0..STEPS).for_each(|step| {
            latest += 1 + dice.roll(3) as i64;
            match dice.roll(6) {
                0 | 1 => stage.feed.add(latest),
                2 => stage.feed.idle_until(latest),
                3 => stage.feed.change(),
                4 => era.settle(era.shared.bytes.outstanding()),
                _ => era.host.advance(step as f64),
            }
        });
        stage.feed.idle_until(latest + 1);
        era.settle(era.shared.bytes.outstanding());
        era.host.advance(STEPS as f64);
        let expected: Vec<i64> = stage
            .feed
            .entries
            .borrow()
            .keys()
            .map(|version| version.0)
            .collect();
        assert_eq!(held(era), expected);
        assert_eq!(era.version.get(), Version(latest + 1));
        assert_eq!(stage.outcome.get(), None);
    });
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Release {
    Cursor,
    Read,
}

#[derive(Default)]
struct Shelf {
    changes: Cell<usize>,
    changed: Trigger,
    released: RefCell<Vec<Release>>,
}

struct Lease {
    shelf: Rc<Shelf>,
    release: Release,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.shelf.released.borrow_mut().push(self.release.clone());
    }
}

struct SilentCursor(Lease);

impl Cursor for SilentCursor {
    fn more(&self) -> Operation<()> {
        let read = Lease {
            shelf: self.0.shelf.clone(),
            release: Release::Read,
        };
        async move {
            let _read = read;
            pending().await
        }
        .boxed_local()
    }

    fn next_arrival(&self) -> Result<Option<Arrival>, Fault> {
        Ok(None)
    }

    fn version(&self) -> Version {
        Version(0)
    }

    fn popped(&self) -> Version {
        Version(0)
    }

    fn least_known_committed(&self) -> Version {
        Version(0)
    }
}

struct ShelfSource(Rc<Shelf>);

impl Source for ShelfSource {
    fn changed(&self) -> Operation<()> {
        match self.0.changes.get() {
            0 => self.0.changed.next().boxed_local(),
            _ => ready(Ok(())).boxed_local(),
        }
    }

    fn peek(&self, _: Version, _: Option<Version>) -> Result<Option<Box<dyn Cursor>>, Fault> {
        self.0.changes.set(self.0.changes.get() - 1);
        Ok(Some(Box::new(SilentCursor(Lease {
            shelf: self.0.clone(),
            release: Release::Cursor,
        }))))
    }
}

fn browse(changes: usize) -> (Rig, Rc<Shelf>) {
    let rig = Rig::new(Setup::default());
    let shelf = Rc::new(Shelf::default());
    shelf.changes.set(changes);
    let pull = Pull {
        generation: rig.era.clone(),
        source: Box::new(ShelfSource(shelf.clone())),
        begin: Version(1),
        end: None,
        knowledge: Knowledge::Untold,
    };
    TaskId::detach(pull.run().map(drop).boxed_local());
    (rig, shelf)
}

#[test]
fn a_change_seen_at_once_replaces_the_cursor_before_its_read_is_given_up() {
    let (_rig, shelf) = browse(2);
    assert_eq!(*shelf.released.borrow(), [Release::Cursor, Release::Read]);
}

#[test]
fn a_change_seen_after_waiting_gives_up_the_read_before_its_cursor() {
    let (_rig, shelf) = browse(1);
    assert!(shelf.released.borrow().is_empty());
    shelf.changes.set(1);
    shelf.changed.fire();
    assert_eq!(*shelf.released.borrow(), [Release::Read, Release::Cursor]);
}
