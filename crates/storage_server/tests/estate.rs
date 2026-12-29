use std::{
    cell::{Cell, RefCell},
    ops::Range,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    selector::{Anchor, KeySelector},
    version::Version,
};
use crustacean_runtime::{
    event::Event,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_storage_server::{
    cache::queries::{Tenure, cached_around, tenure_of},
    estate::{ALL_KEYS_END, Deed, Estate, Kinship, Layout, Tenancy},
    shard_assignment::Holding,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, ready},
};

const KEYS: u8 = 12;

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

struct Fetch(Rc<Cell<usize>>);

impl Drop for Fetch {
    fn drop(&mut self) {
        self.0.set(self.0.get() - 1);
    }
}

type Holdings = Estate<Machine, Fetch, ()>;

struct Dice(u64);

impl Dice {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

fn key(number: u8) -> Bytes {
    match number {
        0 => Bytes::new(),
        KEYS => ALL_KEYS_END,
        number => Bytes::copy_from_slice(&[number]),
    }
}

fn range(begin: u8, end: u8) -> KeyRange {
    KeyRange::new(key(begin), key(end)).unwrap()
}

fn deed(shard: u64) -> Deed {
    Deed {
        shard,
        desired: shard,
        version: Version(shard as i64),
    }
}

fn started(fetches: &Rc<Cell<usize>>) -> Tenancy<Fetch, ()> {
    fetches.set(fetches.get() + 1);
    Tenancy::Arriving(Fetch(fetches.clone()))
}

fn found(layout: Layout) -> Holdings {
    let estate = Estate::new(Machine);
    let everything = range(0, KEYS);
    estate
        .place(layout, everything, Tenancy::Unassigned, Deed::default())
        .unwrap();
    estate
}

fn holdings(estate: &Holdings) -> Vec<Holding> {
    let shard = |number| estate.at(&key(number)).unwrap().shard.holding();
    (0..KEYS).map(shard).collect()
}

#[test]
fn shards_agree_with_a_flat_list_of_keys() {
    for seed in 1..400 {
        let mut dice = Dice(seed);
        let estate = found(Layout::Logical);
        let fetches = Rc::default();
        let mut expected = vec![Holding::Unassigned; KEYS.into()];
        for _ in 0..30 {
            let first = dice.below(KEYS.into()) as u8;
            let last = first + 1 + dice.below((KEYS - first).into()) as u8;
            let since = estate.changes();
            let tenancy = match dice.below(3) {
                0 => Tenancy::Unassigned,
                1 => started(&fetches),
                _ => Tenancy::Readable,
            };
            let holding = tenancy.holding();
            let placed = range(first, last);
            let pieces = estate.survey(&placed);
            assert_eq!(
                pieces
                    .pieces
                    .iter()
                    .filter(|piece| piece.shard.is_none())
                    .count(),
                1
            );
            for piece in &pieces.pieces {
                if let Some(shard) = &piece.shard {
                    let kept = match shard.holding() {
                        Holding::Arriving => started(&fetches),
                        Holding::Readable => Tenancy::Readable,
                        Holding::Unassigned | Holding::MovingIn => Tenancy::Unassigned,
                    };
                    estate
                        .place(Layout::Logical, piece.range.clone(), kept, shard.deed)
                        .unwrap();
                }
            }
            drop(pieces);
            estate
                .place(Layout::Logical, placed.clone(), tenancy, Deed::default())
                .unwrap();
            expected[first.into()..last.into()].fill(holding);
            assert_eq!(holdings(&estate), expected);
            assert!(!estate.has_kept(&placed, since));
            let shards = estate.all();
            assert!(
                shards
                    .windows(2)
                    .all(|pair| pair[0].range.end() == pair[1].range.begin())
            );
            assert_eq!(
                shards
                    .iter()
                    .filter(|lot| lot.shard.holding() == Holding::Arriving)
                    .count(),
                fetches.get()
            );
            drop(shards);
            estate
                .merge(Layout::Logical, Kinship::Tenure, &placed)
                .unwrap();
            assert_eq!(holdings(&estate), expected);
            let readable = expected[first.into()..last.into()]
                .iter()
                .all(|holding| *holding == Holding::Readable);
            assert_eq!(estate.is_readable(&placed), readable);
        }
        estate
            .merge(Layout::Logical, Kinship::Tenure, &range(0, KEYS))
            .unwrap();
        let merged = estate.all();
        assert!(merged.windows(2).all(|pair| {
            let holding = pair[0].shard.holding();
            holding != pair[1].shard.holding() || holding == Holding::Arriving
        }));
        drop(merged);
        drop(estate);
        assert_eq!(fetches.get(), 0);
    }
}

#[test]
fn a_selector_is_served_by_neighbouring_readable_shards() {
    let estate = found(Layout::Logical);
    for (begin, end) in [(2, 4), (4, 7), (8, 9)] {
        estate
            .place(
                Layout::Logical,
                range(begin, end),
                Tenancy::Readable,
                Deed::default(),
            )
            .unwrap();
    }
    let around = |number, anchor, offset| {
        let served = estate.served_around(&KeySelector {
            key: key(number),
            anchor,
            offset,
        });
        served.map_err(|fault| fault.code)
    };
    assert_eq!(around(5, Anchor::BeforeKey, 1), Ok(range(4, 7)));
    assert_eq!(around(3, Anchor::BeforeKey, 1), Ok(range(2, 7)));
    assert_eq!(around(7, Anchor::BeforeKey, 0), Ok(range(2, 7)));
    assert_eq!(around(8, Anchor::AfterKey, 0), Ok(range(8, 9)));
    assert_eq!(
        around(7, Anchor::BeforeKey, 1),
        Err(ErrorCode::WRONG_SHARD_SERVER)
    );
    assert_eq!(
        around(0, Anchor::BeforeKey, 0),
        Err(ErrorCode::WRONG_SHARD_SERVER)
    );
}

#[test]
fn a_physical_shard_holds_its_ranges() {
    let estate = found(Layout::Physical);
    let place = |begin, end, shard| {
        estate
            .place(
                Layout::Physical,
                range(begin, end),
                Tenancy::Readable,
                deed(shard),
            )
            .unwrap();
    };
    place(1, 3, 7);
    place(3, 5, 7);
    place(5, 6, 8);
    assert!(estate.is_occupied(7) && estate.is_occupied(8) && !estate.is_occupied(9));
    estate
        .merge(Layout::Physical, Kinship::Deed, &range(1, 6))
        .unwrap();
    let merged = estate.at(&key(4)).unwrap().shard;
    assert_eq!(merged.range, range(1, 5));
    assert!(estate.holds(&merged));
    estate
        .place(
            Layout::Physical,
            range(1, 5),
            Tenancy::Unassigned,
            Deed::default(),
        )
        .unwrap();
    assert!(!estate.holds(&merged));
    assert!(estate.holds(&estate.at(&key(5)).unwrap().shard));
}

#[test]
fn a_shard_keeps_its_keys_when_its_lot_shrinks() {
    let estate = found(Layout::Logical);
    let place = |begin, end| {
        let range = range(begin, end);
        estate
            .place(Layout::Logical, range, Tenancy::Readable, Deed::default())
            .unwrap();
    };
    place(2, 9);
    place(5, 9);
    let lot = estate.at(&key(3)).unwrap();
    assert_eq!(lot.range, range(2, 5));
    assert_eq!(lot.shard.range, range(2, 9));
    let start = KeySelector::first_at_or_after(key(3));
    assert_eq!(estate.served_around(&start).unwrap(), range(2, 9));
}

struct Release {
    name: &'static str,
    released: Rc<RefCell<Vec<&'static str>>>,
}

impl Drop for Release {
    fn drop(&mut self) {
        self.released.borrow_mut().push(self.name);
    }
}

#[test]
fn surveyed_shards_are_released_from_the_last_to_the_first() {
    let estate: Estate<Machine, Release, ()> = Estate::new(Machine);
    let released = Rc::new(RefCell::new(Vec::new()));
    [("a", 0, 3), ("b", 3, 5), ("c", 5, 7), ("d", 7, 10)]
        .into_iter()
        .for_each(|(name, begin, end)| {
            let released = released.clone();
            let arriving = Tenancy::Arriving(Release { name, released });
            let placed = estate.place(Layout::Logical, range(begin, end), arriving, deed(0));
            assert_eq!(placed.map_err(|fault| fault.code), Ok(()));
        });
    let survey = estate.survey(&range(1, 9));
    let whole = survey.extent().unwrap();
    let vacated = estate.place(Layout::Logical, whole, Tenancy::Unassigned, deed(0));
    assert_eq!(vacated.map_err(|fault| fault.code), Ok(()));
    assert!(released.borrow().is_empty());
    drop(survey);
    assert_eq!(*released.borrow(), ["c", "b", "d", "a"]);
}

#[test]
fn a_cached_range_answers_only_for_itself() {
    let estate = found(Layout::Logical);
    let place = |range, tenancy| {
        let placed = estate.place(Layout::Logical, range, tenancy, Deed::default());
        assert_eq!(placed.map_err(|fault| fault.code), Ok(()));
    };
    place(range(2, 4), Tenancy::Readable);
    place(range(4, 7), Tenancy::Readable);
    place(range(8, 9), started(&Rc::default()));
    let around = |number, offset| {
        let start = KeySelector {
            key: key(number),
            anchor: Anchor::BeforeKey,
            offset,
        };
        cached_around(&estate, &start).map_err(|fault| fault.code)
    };
    assert_eq!(around(5, 1), Ok(range(4, 7)));
    assert_eq!(around(4, 0), Ok(range(2, 4)));
    assert_eq!(around(8, 1), Err(ErrorCode::FUTURE_VERSION));
    assert_eq!(around(8, 0), Err(ErrorCode::WRONG_SHARD_SERVER));
    let tenures = [3, 8, 7].map(|number| tenure_of(&estate, &key(number)));
    assert_eq!(
        tenures,
        [Tenure::Readable, Tenure::Arriving, Tenure::Unassigned]
    );
}
