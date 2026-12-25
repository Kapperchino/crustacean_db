use std::{cell::RefCell, rc::Rc};

use crustacean_redwood_pager::{
    ids::PageId,
    meter::{Access, Count, Meter, Origin},
    shelf::{Cache, Item, Shelf, Touch},
};
use crustacean_runtime::{
    eventual::{Eventual, Settler},
    fault::Fault,
};

const ATTEMPTS: u32 = 100;

#[derive(Default)]
struct Tally(RefCell<Vec<Count>>);

impl Meter for Tally {
    fn count(&self, count: Count) {
        self.0.borrow_mut().push(count);
    }

    fn observe(&self, _access: Access, _origin: Origin) {}
}

struct Bench {
    shelf: Rc<Shelf<u32>>,
    cache: Cache<u32>,
    tally: Tally,
}

impl Bench {
    fn new(limit: i64) -> Self {
        let shelf = Shelf::new(limit);
        Self {
            cache: Cache::new(shelf.clone(), ATTEMPTS),
            shelf,
            tally: Tally::default(),
        }
    }

    fn touch(&self, page: u32, touch: Touch) -> Option<u32> {
        let found = self.cache.find(PageId(page), 10, touch, &self.tally);
        match found {
            Some(item) => item.content.outcome().and_then(|outcome| outcome.ok()),
            None => {
                self.cache.fill(PageId(page), settled(page));
                None
            }
        }
    }

    fn holds(&self, page: u32) -> bool {
        self.cache.probe(PageId(page)).is_some()
    }

    fn held(&self, pages: impl Iterator<Item = u32>) -> Vec<u32> {
        pages.filter(|page| self.holds(*page)).collect()
    }
}

fn settled(page: u32) -> Item<u32> {
    Item {
        content: Eventual::ready(page),
        writing: Eventual::ready(()),
    }
}

#[test]
fn the_least_recently_hit_page_leaves_first() {
    let bench = Bench::new(30);
    (0..3).for_each(|page| assert_eq!(bench.touch(page, Touch::Hit), None));
    assert_eq!(bench.touch(0, Touch::Hit), Some(0));
    assert_eq!(bench.touch(1, Touch::Quiet), Some(1));
    bench.touch(3, Touch::Hit);
    assert_eq!(bench.held(0..4), [0, 2, 3]);
    assert_eq!(bench.shelf.used(), 30);
    assert_eq!(*bench.tally.0.borrow(), [Count::EvictUnhit]);
}

#[test]
fn a_prioritized_page_leaves_after_the_next_commit() {
    let bench = Bench::new(40);
    (0..4).for_each(|page| assert_eq!(bench.touch(page, Touch::Hit), None));
    bench.cache.prioritize(PageId(3));
    bench.cache.prioritize(PageId(2));
    bench.cache.prioritize(PageId(3));
    assert_eq!(bench.shelf.prioritized(), 2);
    bench.touch(4, Touch::Hit);
    assert_eq!(bench.held(0..5), [1, 2, 3, 4]);
    bench.cache.flush_prioritized();
    assert_eq!(bench.shelf.prioritized(), 0);
    bench.touch(5, Touch::Hit);
    bench.touch(6, Touch::Hit);
    assert_eq!(bench.held(0..7), [1, 4, 5, 6]);
}

#[test]
fn a_busy_page_stays_and_ends_the_search() {
    let bench = Bench::new(20);
    let reading = Settler::default();
    bench.cache.find(PageId(0), 10, Touch::Hit, &bench.tally);
    bench.cache.fill(
        PageId(0),
        Item {
            content: reading.eventual(),
            writing: Eventual::ready(()),
        },
    );
    bench.touch(1, Touch::Hit);
    bench.touch(2, Touch::Hit);
    assert_eq!(bench.cache.count(), 3);
    assert_eq!(*bench.tally.0.borrow(), [Count::EvictFail]);
    bench.touch(3, Touch::Hit);
    assert_eq!(bench.held(0..4), [0, 2, 3]);
    reading.settle(Ok(9));
}

#[test]
fn caches_share_a_budget_with_outside_reservations() {
    let bench = Bench::new(30);
    let other = Cache::new(bench.shelf.clone(), ATTEMPTS);
    (0..3).for_each(|page| assert_eq!(bench.touch(page, Touch::Hit), None));
    bench.shelf.reserved().set(10);
    other.find(PageId(0), 10, Touch::Hit, &bench.tally);
    other.fill(PageId(0), settled(100));
    assert_eq!((bench.cache.count(), other.count()), (1, 1));
    assert_eq!(bench.shelf.used(), 30);
    bench.cache.prioritize(PageId(2));
    bench.cache.clear();
    assert_eq!((bench.cache.count(), other.count()), (0, 1));
    assert_eq!(bench.shelf.prioritized(), 0);
    other.clear();
    bench.shelf.reserved().set(0);
    assert_eq!((bench.shelf.used(), bench.shelf.count()), (0, 0));
}

#[test]
fn clearing_cancels_pending_reads() {
    let bench = Bench::new(100);
    let endless = Settler::<u32>::default();
    let signal = endless.eventual();
    let content = Eventual::launch(async move { signal.await });
    bench.cache.find(PageId(0), 10, Touch::Hit, &bench.tally);
    bench.cache.fill(
        PageId(0),
        Item {
            content: content.clone(),
            writing: Eventual::ready(()),
        },
    );
    bench.cache.clear();
    assert_eq!(content.outcome(), Some(&Err(Fault::CANCELLED)));
}
