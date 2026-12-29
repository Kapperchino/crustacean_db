use std::{cell::RefCell, ops::Range, rc::Rc};

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    event::Event,
    eventual::Eventual,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_storage_server::{
    arriving::{Arriving, Grounds, Surveyor, publish, split},
    delivery::Phase,
    estate::{ALL_KEYS_END, Deed, Estate, Layout, Tenancy},
    shard_assignment::Holding,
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
    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        done()
    }
    fn pause_about(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        done()
    }
    fn hand_over(&self, _priority: Priority) -> Operation<()> {
        done()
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

type Update = RefCell<Vec<u8>>;

struct Survey {
    layout: Layout,
    log: RefCell<Vec<String>>,
}

impl Survey {
    fn note(&self, entry: String) {
        self.log.borrow_mut().push(entry);
    }
}

impl Surveyor for Survey {
    type Contents = Update;

    fn layout(&self) -> Layout {
        self.layout
    }

    fn arrive(&self, range: KeyRange) -> Rc<Arriving<Update>> {
        self.note(format!("arrive {:?}", range.begin()));
        fetched(range)
    }

    fn announce(&self, _: &KeyRange, holding: Holding, deed: Deed) {
        self.note(format!("announce {holding:?} {}", deed.shard));
    }

    fn offer(&self, range: &KeyRange) {
        self.note(format!("available {:?}", range.end()));
    }
}

fn key(text: &'static str) -> Bytes {
    match text {
        "end" => ALL_KEYS_END,
        text => Bytes::from_static(text.as_bytes()),
    }
}

fn range(begin: &'static str, end: &'static str) -> KeyRange {
    KeyRange::new(key(begin), key(end)).unwrap()
}

fn fetched(range: KeyRange) -> Rc<Arriving<Update>> {
    Arriving::begin(range, |_| Eventual::launch(pending::<Result<(), Fault>>()))
}

fn withhold(arriving: &Arriving<Update>, version: i64, mutation: u8) -> Result<(), Fault> {
    arriving.withhold(Version(version), RefCell::default, |update| {
        update.borrow_mut().push(mutation);
    })
}

fn updates(arriving: &Arriving<Update>) -> Vec<(i64, Vec<u8>)> {
    let withheld = arriving.take_withheld().into_iter();
    withheld
        .map(|update| (update.version.0, update.contents.take()))
        .collect()
}

fn grounds(layout: Layout, arriving: &Rc<Arriving<Update>>) -> Grounds<Machine, Update, ()> {
    let grounds = Estate::new(Machine);
    let place = |range, tenancy, deed| grounds.place(layout, range, tenancy, deed).unwrap();
    place(range("", "end"), Tenancy::Unassigned, Deed::default());
    let deed = Deed {
        shard: 7,
        desired: 7,
        version: Version(3),
    };
    place(range("b", "f"), Tenancy::Arriving(arriving.clone()), deed);
    grounds
}

#[test]
fn updates_are_withheld_by_version() {
    let arriving = fetched(range("b", "f"));
    for (version, mutation) in [(4, 1), (4, 2), (6, 3), (9, 4)] {
        assert_eq!(withhold(&arriving, version, mutation), Ok(()));
    }
    assert!(withhold(&arriving, 8, 5).is_err());
    assert_eq!(arriving.fetch_at(Version(5)), Ok(()));
    assert!(arriving.fetch_at(Version(4)).is_err());
    assert_eq!(updates(&arriving), [(6, vec![3]), (9, vec![4])]);
    assert_eq!(arriving.withholds(), 0);
}

#[test]
fn whoever_waits_is_released_when_the_shard_goes() {
    let arriving = fetched(range("b", "f"));
    let [copied, opened] = [arriving.copied(), arriving.opened()];
    assert_eq!(copied.outcome(), None);
    drop(arriving);
    assert_eq!([copied.outcome(), opened.outcome()], [Some(Ok(())); 2]);
}

#[test]
fn a_split_keeps_the_copied_part_and_fetches_the_rest() {
    for (layout, announced) in [
        (Layout::Logical, None),
        (Layout::Physical, Some("announce Arriving 7")),
    ] {
        let arriving = fetched(range("b", "f"));
        arriving.enter(Phase::Fetching);
        arriving.fetch_at(Version(5)).unwrap();
        let grounds = grounds(layout, &arriving);
        let survey = Survey {
            layout,
            log: RefCell::default(),
        };
        let earlier = split(&grounds, &survey, arriving, &key("d")).unwrap();
        assert_eq!(*earlier.range(), range("b", "d"));
        assert_eq!(
            (earlier.phase(), earlier.fetched()),
            (Phase::Fetching, Version(5))
        );
        let later = grounds.at(&key("d")).unwrap();
        assert_eq!(later.range, range("d", "f"));
        assert_eq!(later.shard.holding(), Holding::Arriving);
        let expected = announced.into_iter().chain(["arrive b\"d\""]);
        assert_eq!(*survey.log.borrow(), expected.collect::<Vec<_>>());
    }
}

#[test]
fn a_published_shard_is_readable_and_merged() {
    for (layout, merged) in [(Layout::Logical, "h"), (Layout::Physical, "f")] {
        let arriving = fetched(range("b", "f"));
        let grounds = grounds(layout, &arriving);
        let neighbour = Deed {
            shard: 9,
            desired: 9,
            version: Version(3),
        };
        grounds
            .place(layout, range("f", "h"), Tenancy::Readable, neighbour)
            .unwrap();
        let survey = Survey {
            layout,
            log: RefCell::default(),
        };
        let opened = arriving.opened();
        publish(&grounds, &survey, arriving).unwrap();
        assert_eq!(opened.outcome(), Some(Ok(())));
        let lot = grounds.at(&key("c")).unwrap();
        assert!(lot.shard.is_readable());
        assert_eq!(lot.range, range("b", merged));
    }
}
