mod support;

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    rc::Rc,
};

use crustacean_redwood_pager::{
    binding::Shape,
    envelope, faults,
    ids::{PageId, QueueId, Version},
    leaf::{Leaf, Link},
    page::{Dimensions, Page},
    queue::{End, Queue},
    record::{PageIds, Retired, Retirements},
    space::Space,
};
use crustacean_runtime::{
    eventual::{Eventual, Settler},
    fault::Fault,
};
use support::{TestPage, World, violations};

const LOGICAL: usize = 300;
const EXTENT_PAGES: u32 = 4;
const SIZE: Dimensions = Dimensions {
    logical: LOGICAL,
    physical: LOGICAL,
};

struct Shop {
    world: World,
    pages: RefCell<BTreeMap<PageId, TestPage>>,
    next: Cell<u32>,
    failure: Settler<()>,
    recycled: RefCell<Vec<PageId>>,
    recycled_extents: RefCell<Vec<PageId>>,
    exhausted: Cell<bool>,
}

impl Shop {
    fn new(world: &World) -> Rc<Self> {
        Rc::new(Self {
            world: world.clone(),
            pages: RefCell::default(),
            next: Cell::new(100),
            failure: Settler::default(),
            recycled: RefCell::default(),
            recycled_extents: RefCell::default(),
            exhausted: Cell::new(false),
        })
    }

    fn grow(&self, pages: u32) -> PageId {
        PageId(self.next.replace(self.next.get() + pages))
    }

    fn shorten(&self, id: PageId, end: usize) {
        let page = self.pages.borrow()[&id].clone();
        let leaf = Leaf(page.clone());
        leaf.relink(&Link { end, ..leaf.link() });
        leaf.clear(end..leaf.capacity());
        envelope::seal(&page, id).expect("the page is sealed");
    }

    fn slowly<T: Clone + 'static>(
        self: &Rc<Self>,
        value: impl Fn(&Self) -> T + 'static,
    ) -> Eventual<T> {
        let shop = self.clone();
        match self.world.below(3) {
            0 => Eventual::ready(value(&shop)),
            _ => Eventual::launch(async move {
                shop.world.latency().await?;
                Ok(value(&shop))
            }),
        }
    }
}

impl Space for Shop {
    type Host = World;
    type Page = TestPage;

    fn host(&self) -> &World {
        &self.world
    }

    fn pages_per_extent(&self) -> u32 {
        EXTENT_PAGES
    }

    fn failure(&self) -> Eventual<()> {
        self.failure.eventual()
    }

    fn blank(&self) -> TestPage {
        TestPage::new(SIZE)
    }

    fn store(self: Rc<Self>, id: PageId, page: &TestPage) {
        page.write(|bytes| envelope::stamp(bytes, id, Version(1), 0.0));
        envelope::seal(page, id).expect("the page is sealed");
        let earlier = self.pages.borrow_mut().insert(id, page.duplicate());
        assert!(earlier.is_none(), "queue pages are written once");
    }

    fn load(self: Rc<Self>, id: PageId) -> Eventual<TestPage> {
        self.slowly(move |shop| shop.pages.borrow()[&id].clone())
    }

    fn load_extent(self: Rc<Self>, id: PageId) -> Eventual<TestPage> {
        self.slowly(move |shop| {
            let bytes = (0..EXTENT_PAGES)
                .flat_map(|page| {
                    shop.pages
                        .borrow()
                        .get(&id.plus(page))
                        .map_or(vec![0; LOGICAL], TestPage::raw)
                })
                .collect();
            let length = LOGICAL * EXTENT_PAGES as usize;
            TestPage::from_bytes(
                Dimensions {
                    logical: length,
                    physical: length,
                },
                bytes,
            )
        })
    }

    fn leave_extent(&self) {}

    fn page_of_extent(&self, extent: &TestPage, place: usize) -> Result<TestPage, Fault> {
        let start = place * LOGICAL;
        extent.portion(start..start + LOGICAL)
    }

    fn condemn(&self, _id: PageId, fault: Fault) -> Fault {
        fault
    }

    fn allocate(self: Rc<Self>) -> Eventual<PageId> {
        match self.exhausted.get() {
            true => Eventual::settled(Err(Fault::INTERNAL)),
            false => self.slowly(|shop| shop.grow(1)),
        }
    }

    fn allocate_extent(self: Rc<Self>, _queue: QueueId) -> Eventual<PageId> {
        self.slowly(|shop| shop.grow(EXTENT_PAGES))
    }

    fn recycle(self: Rc<Self>, id: PageId) {
        self.pages
            .borrow_mut()
            .remove(&id)
            .expect("the page was written");
        self.recycled.borrow_mut().push(id);
    }

    fn recycle_extent(self: Rc<Self>, id: PageId) {
        self.recycled_extents.borrow_mut().push(id);
    }
}

#[test]
fn a_scattered_queue_behaves_like_a_deque_across_flushes() {
    (1..60).for_each(|seed| {
        let world = World::new(seed);
        let shop = Shop::new(&world);
        let mut queue = Queue::create(&shop, PageIds, QueueId(3), Shape::Scattered, shop.grow(1));
        let mut durable = VecDeque::new();
        let mut back = Vec::new();
        let mut front = Vec::new();
        (0..400_u32).for_each(|number| match world.below(12) {
            0..=4 => {
                queue.push(End::Back, PageId(number));
                back.push(PageId(number));
            }
            5..=6 => {
                queue.push(End::Front, PageId(number));
                front.push(PageId(number));
            }
            7..=9 => {
                let popped = world.finish(queue.pop(None)).expect("the pop succeeds");
                assert_eq!(popped, durable.pop_front());
            }
            _ => {
                world
                    .finish(Eventual::launch(queue.clone().flush()))
                    .expect("the flush succeeds");
                std::mem::take(&mut front)
                    .into_iter()
                    .rev()
                    .for_each(|record| durable.push_front(record));
                durable.extend(back.drain(..));
                assert_eq!(queue.counts().records as usize, durable.len());
                let state = queue.state();
                if world.below(2) == 0 {
                    queue.cancel();
                    queue = Queue::recover(&shop, PageIds, &state);
                    assert_eq!(queue.state(), state);
                }
                let peeked = world
                    .finish(Eventual::launch(queue.clone().peek_all()))
                    .expect("the peek succeeds");
                assert_eq!(peeked, Vec::from(durable.clone()));
            }
        });
        queue.cancel();
        world.run();
    });
}

#[test]
fn concurrent_pops_and_pushes_keep_their_order() {
    (1..40).for_each(|seed| {
        let world = World::new(seed);
        let shop = Shop::new(&world);
        let queue = Queue::create(&shop, PageIds, QueueId(3), Shape::Scattered, shop.grow(1));
        (0..3000).for_each(|number| queue.push(End::Back, PageId(number)));
        world
            .finish(Eventual::launch(queue.clone().flush()))
            .expect("the flush succeeds");
        let popped: Vec<_> = (0..3100).map(|_| queue.pop(None)).collect();
        let popped: Vec<_> = popped
            .into_iter()
            .map(|pop| world.finish(pop).expect("the pop succeeds"))
            .collect();
        let expected: Vec<_> = (0..3100)
            .map(|number| (number < 3000).then_some(PageId(number)))
            .collect();
        assert_eq!(popped, expected);
        assert_eq!(queue.counts().pages, 1);
        queue.cancel();
    });
}

#[test]
fn a_limit_holds_back_later_records() {
    let world = World::new(5);
    let shop = Shop::new(&world);
    let queue = Queue::create(
        &shop,
        Retirements,
        QueueId(1),
        Shape::Scattered,
        shop.grow(1),
    );
    let record = |version: i64| Retired {
        version: Version(version),
        page: PageId(version as u32),
    };
    (0..10).for_each(|version| queue.push(End::Back, record(version)));
    world
        .finish(Eventual::launch(queue.clone().flush()))
        .expect("the flush succeeds");
    let popped: Vec<_> = (0..12)
        .map(|_| {
            world
                .finish(queue.pop(Some(record(4))))
                .expect("the pop succeeds")
        })
        .collect();
    let expected: Vec<_> = (0..12)
        .map(|version| (version < 5).then(|| record(version)))
        .collect();
    assert_eq!(popped, expected);
    queue.cancel();
}

#[test]
fn an_extent_queue_replays_everything_that_was_flushed() {
    (1..60).for_each(|seed| {
        let world = World::new(seed);
        let shop = Shop::new(&world);
        let first = shop.grow(EXTENT_PAGES);
        let mut queue = Queue::create(&shop, PageIds, QueueId(5), Shape::Extents, first);
        let mut expected = VecDeque::new();
        (0..12_u32).for_each(|round| {
            (0..world.below(300) as u32).for_each(|number| {
                queue.push(End::Back, PageId(round * 1000 + number));
                expected.push_back(PageId(round * 1000 + number));
            });
            world
                .finish(Eventual::launch(queue.clone().flush()))
                .expect("the flush succeeds");
            let state = queue.state();
            queue.cancel();
            queue = Queue::recover(&shop, PageIds, &state);
            let replayed = Rc::new(RefCell::new(Vec::new()));
            let received = replayed.clone();
            world
                .finish(Eventual::launch(queue.clone().replay(move |records| {
                    received.borrow_mut().extend(records);
                })))
                .expect("the replay succeeds");
            assert_eq!(*replayed.borrow(), Vec::from(expected.clone()));
            queue.reset_head();
            (0..world.below(200)).for_each(|_| {
                let popped = world.finish(queue.pop(None)).expect("the pop succeeds");
                assert_eq!(popped, expected.pop_front());
            });
        });
        let recycled = shop.recycled_extents.borrow();
        assert!(recycled.windows(2).all(|pair| pair[0] < pair[1]));
        queue.cancel();
    });
}

#[test]
fn a_failure_reaches_waiting_readers() {
    let world = World::new(2);
    let shop = Shop::new(&world);
    let queue = Queue::create(&shop, PageIds, QueueId(3), Shape::Scattered, shop.grow(1));
    (0..2000).for_each(|number| queue.push(End::Back, PageId(number)));
    world
        .finish(Eventual::launch(queue.clone().flush()))
        .expect("the flush succeeds");
    let pops: Vec<_> = (0..2000).map(|_| queue.pop(None)).collect();
    shop.failure.settle(Err(Fault::IO));
    assert!(
        pops.iter()
            .any(|pop| pop.outcome() == Some(&Err(Fault::IO)))
    );
    queue.cancel();
}

const STALE_ENDS: [usize; 3] = [0, 8, 13];

fn shortened_queue(world: &World, shop: &Rc<Shop>, shape: Shape, end: usize) -> Rc<TestQueue> {
    let first = shop.grow(EXTENT_PAGES);
    let queue = Queue::create(shop, PageIds, QueueId(3), shape, first);
    (0..200).for_each(|number| queue.push(End::Back, PageId(number + 7)));
    world
        .finish(Eventual::launch(queue.clone().flush()))
        .expect("the flush succeeds");
    (0..3).for_each(|number| {
        let popped = world.finish(queue.pop(None)).expect("the pop succeeds");
        assert_eq!(popped, Some(PageId(number + 7)));
    });
    let state = queue.state();
    assert_eq!(state.head.offset, 12);
    queue.cancel();
    shop.shorten(state.head.page, end);
    Queue::recover(shop, PageIds, &state)
}

type TestQueue = Queue<Shop, PageIds>;

#[test]
fn a_stale_page_that_ends_too_early_fails_the_pop() {
    STALE_ENDS.into_iter().for_each(|end| {
        let world = World::new(end as u64 + 1);
        let shop = Shop::new(&world);
        let queue = shortened_queue(&world, &shop, Shape::Scattered, end);
        let position = queue.state().head;
        assert_eq!(world.finish(queue.pop(None)), Err(Fault::INTERNAL));
        assert_eq!(queue.state().head, position);
        assert_eq!(violations().len(), 1);
        queue.cancel();
    });
}

#[test]
fn a_stale_page_that_ends_too_early_fails_the_replay() {
    STALE_ENDS.into_iter().for_each(|end| {
        let world = World::new(end as u64 + 1);
        let shop = Shop::new(&world);
        let queue = shortened_queue(&world, &shop, Shape::Extents, end);
        let received = Rc::new(Cell::new(0));
        let receiver = received.clone();
        let replay = Eventual::launch(
            queue
                .clone()
                .replay(move |records| receiver.set(receiver.get() + records.len())),
        );
        assert_eq!(world.finish(replay), Err(Fault::INTERNAL));
        assert_eq!(received.get(), 0);
        assert_eq!(violations().len(), 1);
        queue.cancel();
    });
}

#[test]
fn a_replay_that_misses_records_is_reported() {
    let world = World::new(6);
    let shop = Shop::new(&world);
    let first = shop.grow(EXTENT_PAGES);
    let queue = Queue::create(&shop, PageIds, QueueId(5), Shape::Extents, first);
    (0..200).for_each(|number| queue.push(End::Back, PageId(number)));
    world
        .finish(Eventual::launch(queue.clone().flush()))
        .expect("the flush succeeds");
    let mut state = queue.state();
    queue.cancel();
    state.counts.records += 1;
    let queue = Queue::recover(&shop, PageIds, &state);
    let replay = Eventual::launch(queue.clone().replay(drop));
    assert_eq!(world.finish(replay), Err(Fault::INTERNAL));
    assert_eq!(violations().len(), 1);
    assert_eq!(
        world.events().last().map(|event| event.kind),
        Some(c"RedwoodQueueNumEntriesMisMatch")
    );
    queue.cancel();
}

#[test]
fn a_failed_push_fails_the_flush() {
    let world = World::new(4);
    let shop = Shop::new(&world);
    let queue = Queue::create(&shop, PageIds, QueueId(3), Shape::Scattered, shop.grow(1));
    shop.exhausted.set(true);
    (0..300).for_each(|number| queue.push(End::Back, PageId(number)));
    let flush = Eventual::launch(queue.clone().flush());
    assert_eq!(world.finish(flush), Err(faults::BROKEN_PROMISE));
    queue.cancel();
}

#[test]
fn a_busy_queue_cannot_finish_its_flush() {
    let world = World::new(4);
    let shop = Shop::new(&world);
    let queue = Queue::create(&shop, PageIds, QueueId(3), Shape::Scattered, shop.grow(1));
    (0..3000).for_each(|number| queue.push(End::Back, PageId(number)));
    assert_eq!(queue.finish_flush(), Err(Fault::INTERNAL));
    queue.cancel();
}
