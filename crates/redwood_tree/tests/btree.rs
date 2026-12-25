mod desk;
mod dice;

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ops::Bound,
    rc::Rc,
};

use crustacean_core::version::Version;
use crustacean_redwood_tree::{
    DB_BEGIN, DB_END,
    btree::BTree,
    cursor::Direction,
    decoded::Meter,
    node::HEADER_SIZE,
    pager::{Caching, Purpose},
    record::Record,
    search::Appetite,
    shelf::{Settings, Shelf, SweepLimits},
    split::Slack,
    store::{Ending, Prefetching, Range, Sink, read_range, read_value},
    witness::Witness,
};
use crustacean_runtime::fault::Fault;
use desk::{Desk, Sharing, Sheet, violations};
use dice::Dice;

type Contents = BTreeMap<Vec<u8>, Vec<u8>>;
type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

const ALPHABET: usize = 5;

#[derive(Default)]
struct Collected {
    pairs: Pairs,
    pages: usize,
}

impl Sink<Desk> for Collected {
    fn take(&mut self, record: Record<'_>) {
        let value = record.value.expect("a leaf record has a value");
        self.pairs.push((record.key.into(), value.into()));
    }

    fn hold(&mut self, _page: &Sheet) {
        self.pages += 1;
    }
}

struct Bench {
    dice: Rc<Dice>,
    desk: Desk,
    witness: Rc<Witness>,
    meter: Meter,
    settings: Settings,
    tree: Rc<BTree<Desk, Desk>>,
    current: Contents,
    versions: BTreeMap<i64, Contents>,
}

impl Bench {
    fn new(seed: u64, sharing: Sharing) -> Self {
        let dice = Rc::new(Dice::seeded(seed));
        let block = [160, 256, 512, 4096][dice.below(4)];
        Self::with_block(dice, sharing, block)
    }

    fn with_block(dice: Rc<Dice>, sharing: Sharing, block: usize) -> Self {
        let desk = Desk::new(dice.clone(), block, sharing);
        let settings = Settings {
            slack: Slack {
                largest: 0.33,
                spread: [0.5, 0.1][dice.below(2)],
            },
            cached_from_height: dice.below(3) as i64,
            imbalance: dice.below(8),
            sweep: SweepLimits {
                batch: 1 + dice.below(5),
                fewest_pages: dice.below(5) as i64,
                most_pages: 1 + dice.below(20) as i64,
            },
        };
        let witness = Rc::<Witness>::default();
        let meter: Meter = Box::leak(Box::new(Cell::new(0)));
        let tree = open(&desk, settings, meter, &witness);
        Self {
            dice,
            desk,
            witness,
            meter,
            settings,
            tree,
            current: Contents::new(),
            versions: BTreeMap::new(),
        }
    }

    fn reopen(self) -> Self {
        drop(self.tree);
        self.desk.crash();
        assert_eq!(self.meter.get(), 0, "a closed tree returns its memory");
        let tree = open(&self.desk, self.settings, self.meter, &self.witness);
        let current = self
            .versions
            .last_key_value()
            .map(|(_, contents)| contents.clone());
        Self {
            tree,
            current: current.unwrap_or_default(),
            ..self
        }
    }

    fn key(&self) -> Vec<u8> {
        let longest = [4, 12, 60][self.dice.below(3)];
        self.dice.text(ALPHABET, longest)
    }

    fn value(&self) -> Vec<u8> {
        let longest = match self.dice.below(20) {
            0 => 900,
            1..5 => 60,
            _ => 8,
        };
        self.dice.text(26, longest)
    }

    fn mutate(&mut self) {
        match self.dice.below(12) {
            0 => {
                let (first, second) = (self.key(), self.key());
                let (begin, end) = (first.clone().min(second.clone()), first.max(second));
                if begin < end {
                    self.tree.clear(&begin, &end);
                    self.current
                        .extract_if(begin..end, |_, _| true)
                        .for_each(drop);
                }
            }
            1 | 2 => {
                let key = self.existing_key().unwrap_or_else(|| self.key());
                self.tree.clear_key(&key);
                self.current.remove(&key);
            }
            3 | 4 => {
                let key = self.existing_key().unwrap_or_else(|| self.key());
                self.set(key);
            }
            _ => {
                let key = self.key();
                self.set(key);
            }
        }
    }

    fn set_numbered(&mut self, count: usize) {
        (0..count).for_each(|number| self.set(format!("{number:06}").into()));
    }

    fn existing_key(&self) -> Option<Vec<u8>> {
        let sought = self.key();
        self.current
            .range(sought..)
            .next()
            .map(|(key, _)| key.clone())
    }

    fn set(&mut self, key: Vec<u8>) {
        let value = self.value();
        self.tree.set(&key, &value);
        self.current.insert(key, value);
    }

    fn commit(&mut self, version: i64) {
        let committed = self.tree.commit(Version(version));
        self.versions.insert(version, self.current.clone());
        self.desk.wait_for(committed).expect("the commit succeeds");
    }

    fn check_range(&self) {
        let versions: Vec<i64> = self.versions.keys().copied().collect();
        if let Some(version) = versions.get(self.dice.below(versions.len().max(1))) {
            let (first, second) = (self.key(), self.key());
            let (begin, end) = (first.clone().min(second.clone()), first.max(second));
            let end = self.dice.maybe(end).unwrap_or(DB_END.into());
            let direction = [Direction::Forward, Direction::Backward][self.dice.below(2)];
            let appetite = Appetite {
                records: 1 + self.dice.below(200) as i64,
                bytes: 1 + self.dice.below(5000) as i64,
            };
            let prefetching = [Prefetching::Siblings, Prefetching::Nothing][self.dice.below(2)];
            let expected =
                expected_range(&self.versions[version], (&begin, &end), direction, appetite);
            let search = self
                .tree
                .search(Version(*version), Purpose::RangeRead, Caching::Keep)
                .expect("the version is readable");
            let read = self.desk.wait_for(async move {
                let range = Range {
                    begin: &begin,
                    end: &end,
                    direction,
                    appetite,
                    prefetching,
                };
                let mut collected = Collected::default();
                let ending = read_range(search, range, &mut collected).await;
                (ending.expect("the read succeeds"), collected.pairs)
            });
            assert_eq!(read, expected);
        }
    }

    fn check_value(&self) {
        if let Some((version, contents)) = self.versions.last_key_value() {
            let key = self
                .dice
                .maybe(())
                .and_then(|()| self.existing_key())
                .unwrap_or_else(|| self.key());
            let expected = contents.get(&key).cloned();
            let search = self
                .tree
                .search(Version(*version), Purpose::PointRead, Caching::Bypass)
                .expect("the version is readable");
            let found = self.desk.wait_for(async move {
                let mut collected = Collected::default();
                read_value(search, &key, &mut collected)
                    .await
                    .expect("the read succeeds");
                collected.pairs.pop().map(|(_, value)| value)
            });
            assert_eq!(found, expected);
        }
    }

    fn check_everything(&self) {
        self.versions.iter().for_each(|(version, contents)| {
            let search = self
                .tree
                .search(Version(*version), Purpose::RangeRead, Caching::Keep)
                .expect("the version is readable");
            let found = self.desk.wait_for(async move {
                let range = Range {
                    begin: DB_BEGIN,
                    end: DB_END,
                    direction: Direction::Forward,
                    appetite: Appetite {
                        records: i64::MAX,
                        bytes: i64::MAX,
                    },
                    prefetching: Prefetching::Nothing,
                };
                let mut collected = Collected::default();
                read_range(search, range, &mut collected)
                    .await
                    .expect("the read succeeds");
                collected.pairs
            });
            let expected: Pairs = contents.clone().into_iter().collect();
            assert_eq!(found, expected, "version {version}");
        });
    }
}

fn open(
    desk: &Desk,
    settings: Settings,
    meter: Meter,
    witness: &Rc<Witness>,
) -> Rc<BTree<Desk, Desk>> {
    let shelf = Shelf::new(
        desk.clone(),
        desk.clone(),
        settings,
        meter,
        Some(witness.clone()),
    );
    let tree = Rc::new(BTree::open(shelf));
    desk.wait_for(tree.opened()).expect("the tree opens");
    tree
}

fn reopening(desk: &Desk, settings: Settings) -> Result<(), Fault> {
    let meter: Meter = Box::leak(Box::new(Cell::new(0)));
    let shelf = Shelf::new(desk.clone(), desk.clone(), settings, meter, None);
    let tree = BTree::open(shelf);
    desk.wait_for(tree.opened())
}

fn expected_range(
    contents: &Contents,
    (begin, end): (&[u8], &[u8]),
    direction: Direction,
    appetite: Appetite,
) -> (Ending, Pairs) {
    let within = contents
        .range::<[u8], _>((Bound::Included(begin), Bound::Excluded(end)))
        .map(|(key, value)| (key.clone(), value.clone()));
    let ordered: Pairs = match direction {
        Direction::Forward => within.collect(),
        Direction::Backward => within.rev().collect(),
    };
    let mut bytes = 0;
    let taken: Pairs = ordered
        .into_iter()
        .take(appetite.records as usize)
        .take_while(|(key, value)| {
            let is_hungry = bytes < appetite.bytes;
            bytes += (key.len() + value.len()) as i64;
            is_hungry
        })
        .collect();
    let bytes: usize = taken
        .iter()
        .map(|(key, value)| key.len() + value.len())
        .sum();
    let ending = match taken.len() as i64 == appetite.records || bytes as i64 >= appetite.bytes {
        true => Ending::Satisfied,
        false => Ending::Exhausted,
    };
    (ending, taken)
}

fn exercise(seed: u64, sharing: Sharing) {
    let mut bench = Bench::new(seed, sharing);
    (1..=12).for_each(|version| {
        let mutations = [3, 30, 300][bench.dice.below(3)];
        (0..mutations).for_each(|_| bench.mutate());
        bench.commit(version);
        bench
            .dice
            .maybe(())
            .into_iter()
            .for_each(|()| bench.desk.evict());
        (0..4).for_each(|_| bench.check_range());
        (0..4).for_each(|_| bench.check_value());
    });
    bench.check_everything();
    let bench = bench.reopen();
    bench.check_everything();
    bench
        .desk
        .wait_for(bench.tree.clear_and_audit())
        .expect("the cleared tree leaves nothing behind");
    assert_eq!(bench.desk.faults(), []);
}

#[test]
fn trees_match_a_model_at_every_version() {
    (1..=60).for_each(|seed| exercise(seed, Sharing::Shared));
}

#[test]
fn trees_split_by_domain_match_a_model() {
    (1..=60).for_each(|seed| exercise(seed, Sharing::ByPrefix));
}

#[test]
fn closing_a_tree_cancels_its_work() {
    (1..=40).for_each(|seed| {
        let mut bench = Bench::new(seed, Sharing::Shared);
        (1..=3).for_each(|version| {
            (0..100).for_each(|_| bench.mutate());
            bench.commit(version);
        });
        (0..100).for_each(|_| bench.mutate());
        let outcome = Rc::new(RefCell::new(None));
        let slot = outcome.clone();
        let committed = bench.tree.commit(Version(4));
        crustacean_runtime::tasks::TaskId::detach(Box::pin(async move {
            let ending = committed.await;
            slot.replace(Some(ending));
        }));
        (0..bench.dice.below(20)).for_each(|_| {
            bench.desk.step();
        });
        let was_finished = outcome.borrow().is_some();
        let committed_version = bench.desk.committed_version();
        if committed_version == 4 {
            bench.versions.insert(4, bench.current.clone());
        }
        let bench = bench.reopen();
        assert!(was_finished || outcome.borrow().as_ref().is_some_and(Result::is_err));
        bench.check_everything();
    });
}

fn filled(seed: u64) -> Bench {
    let mut bench = Bench::new(seed, Sharing::Shared);
    (0..300).for_each(|_| bench.mutate());
    bench.commit(1);
    bench
}

#[test]
fn a_stored_tree_without_a_root_is_an_error() {
    let bench = filled(1);
    let (desk, settings) = (bench.desk.clone(), bench.settings);
    drop(bench);
    desk.crash();
    assert_eq!(reopening(&desk, settings), Ok(()));
    let allocated = desk.allocated();
    desk.lose_root_link();
    assert_eq!(reopening(&desk, settings), Err(Fault::INTERNAL));
    assert_eq!(desk.allocated(), allocated, "no new root was created");
}

#[test]
fn a_failed_write_fails_the_commit() {
    let mut bench = filled(2);
    bench.desk.refuse_writes();
    (0..300).for_each(|_| bench.mutate());
    let committed = bench.tree.commit(Version(2));
    assert_eq!(bench.desk.wait_for(committed), Err(Fault::IO));
    assert_eq!(bench.desk.committed_version(), 1);
}

#[test]
fn damaged_pages_fail_reads_and_commits() {
    (1..=20).for_each(|seed| {
        let mut bench = filled(seed);
        bench
            .desk
            .damage(|bytes| bytes[HEADER_SIZE + 2..].fill(0xff));
        let search = bench
            .tree
            .search(Version(1), Purpose::RangeRead, Caching::Keep)
            .expect("the version is readable");
        let read = bench
            .desk
            .wait_for(async move { read_value(search, b"a", &mut Collected::default()).await });
        assert_eq!(read, Err(Fault::INTERNAL));
        bench.set(b"a".to_vec());
        let committed = bench.tree.commit(Version(2));
        assert_eq!(bench.desk.wait_for(committed), Err(Fault::INTERNAL));
        assert!(!violations().is_empty());
    });
}

#[test]
fn a_range_read_needs_room_for_bytes() {
    let bench = filled(3);
    let search = bench
        .tree
        .search(Version(1), Purpose::RangeRead, Caching::Keep)
        .expect("the version is readable");
    let read = bench.desk.wait_for(async move {
        let range = Range {
            begin: DB_BEGIN,
            end: DB_END,
            direction: Direction::Forward,
            appetite: Appetite {
                records: 1,
                bytes: 0,
            },
            prefetching: Prefetching::Nothing,
        };
        read_range(search, range, &mut Collected::default()).await
    });
    assert_eq!(read, Err(Fault::INTERNAL));
}

fn numbered(seed: u64, block: usize, count: usize) -> Bench {
    let dice = Rc::new(Dice::seeded(seed));
    let mut bench = Bench::with_block(dice, Sharing::Shared, block);
    bench.set_numbered(count);
    bench.commit(1);
    bench
}

#[test]
fn a_late_child_that_fails_stops_the_commit_at_once() {
    let mut bench = numbered(4, 4096, 9_000);
    bench.set_numbered(9_000);
    let committed = bench.tree.commit(Version(2));
    bench.desk.stall_until_fault(40);
    assert_eq!(bench.desk.wait_for(committed), Err(Fault::IO));
}

#[test]
fn an_empty_retired_branch_is_an_error() {
    (1..=10).for_each(|seed| {
        let mut bench = numbered(seed, 160, 2_000);
        bench.tree.clear(DB_BEGIN, DB_END);
        bench.current.clear();
        bench.commit(2);
        bench
            .desk
            .damage(|bytes| bytes[HEADER_SIZE..HEADER_SIZE + 2].fill(0));
        while bench.desk.step() {}
        assert_eq!(bench.desk.faults(), [Fault::INTERNAL]);
    });
}
