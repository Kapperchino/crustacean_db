use std::{
    cell::{Cell, RefCell},
    cmp::Reverse,
    collections::HashMap,
    rc::Rc,
};

use crustacean_runtime::eventual::Eventual;

use crate::{
    ids::PageId,
    meter::{Count, Meter},
    order::{Linked, Links, Order},
};

pub struct Item<P> {
    pub content: Eventual<P>,
    pub writing: Eventual<()>,
}

impl<P> Clone for Item<P> {
    fn clone(&self) -> Self {
        Self {
            content: self.content.clone(),
            writing: self.writing.clone(),
        }
    }
}

impl<P> Item<P> {
    fn is_evictable(&self) -> bool {
        self.content.is_settled() && self.writing.is_settled()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Touch {
    Hit,
    Quiet,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Standing {
    Ordinary,
    Prioritized,
}

#[derive(Default)]
struct Home {
    places: RefCell<HashMap<PageId, usize>>,
    prioritized: Cell<Order>,
}

struct Slot<P> {
    page: PageId,
    home: Rc<Home>,
    size: i64,
    hits: u64,
    arrival: u64,
    standing: Standing,
    links: Links,
    item: Option<Item<P>>,
}

struct Slots<P> {
    slots: Vec<Option<Slot<P>>>,
    vacant: Vec<usize>,
}

impl<P> Slots<P> {
    fn slot(&mut self, place: usize) -> &mut Slot<P> {
        self.slots[place]
            .as_mut()
            .expect("the order holds occupied places")
    }

    fn insert(&mut self, slot: Slot<P>) -> usize {
        match self.vacant.pop() {
            Some(place) => {
                self.slots[place] = Some(slot);
                place
            }
            None => {
                self.slots.push(Some(slot));
                self.slots.len() - 1
            }
        }
    }

    fn remove(&mut self, place: usize) -> Slot<P> {
        self.vacant.push(place);
        self.slots[place]
            .take()
            .expect("the order holds occupied places")
    }

    fn len(&self) -> usize {
        self.slots.len() - self.vacant.len()
    }
}

impl<P> Linked for Slots<P> {
    fn links(&mut self, place: usize) -> &mut Links {
        &mut self.slot(place).links
    }
}

struct Contents<P> {
    slots: Slots<P>,
    order: Order,
    used: i64,
    prioritized: i64,
    arrivals: u64,
}

impl<P> Contents<P> {
    fn add(&mut self, home: &Rc<Home>, page: PageId, size: i64) -> usize {
        self.arrivals += 1;
        self.used += size;
        let place = self.slots.insert(Slot {
            page,
            home: home.clone(),
            size,
            hits: 0,
            arrival: self.arrivals,
            standing: Standing::Ordinary,
            links: Links::default(),
            item: None,
        });
        self.order.append(&mut self.slots, place);
        place
    }

    fn hit(&mut self, place: usize) {
        let slot = self.slots.slot(place);
        slot.hits += 1;
        match slot.standing {
            Standing::Prioritized => {}
            Standing::Ordinary => {
                self.order.remove(&mut self.slots, place);
                self.order.append(&mut self.slots, place);
            }
        }
    }

    fn prioritize(&mut self, home: &Home, place: usize) {
        match self.slots.slot(place).standing {
            Standing::Prioritized => {}
            Standing::Ordinary => {
                self.slots.slot(place).standing = Standing::Prioritized;
                self.prioritized += 1;
                self.order.remove(&mut self.slots, place);
                let mut prioritized = home.prioritized.take();
                prioritized.append(&mut self.slots, place);
                home.prioritized.set(prioritized);
            }
        }
    }

    fn welcome_back(&mut self, home: &Home) {
        let mut prioritized = home.prioritized.take();
        prioritized
            .places(&mut self.slots)
            .into_iter()
            .for_each(|place| {
                self.slots.slot(place).standing = Standing::Ordinary;
                self.prioritized -= 1;
            });
        prioritized.follow(&mut self.slots, self.order);
        self.order = prioritized;
    }

    fn reclaim(&mut self, place: usize) -> Slot<P> {
        match self.slots.slot(place).standing {
            Standing::Prioritized => self.prioritized -= 1,
            Standing::Ordinary => self.order.remove(&mut self.slots, place),
        }
        let slot = self.slots.remove(place);
        self.used -= slot.size;
        slot
    }

    fn evict_oldest(&mut self) -> Eviction<P> {
        match self.order.first() {
            None => Eviction::Impossible,
            Some(place) => match self.slots.slot(place).item.as_ref() {
                Some(item) if item.is_evictable() => {
                    let slot = self.reclaim(place);
                    slot.home.places.borrow_mut().remove(&slot.page);
                    Eviction::Evicted(slot)
                }
                Some(_) | None => {
                    self.order.remove(&mut self.slots, place);
                    self.order.append(&mut self.slots, place);
                    Eviction::Refused
                }
            },
        }
    }
}

enum Eviction<P> {
    Impossible,
    Refused,
    Evicted(Slot<P>),
}

pub struct Shelf<P> {
    contents: RefCell<Contents<P>>,
    limit: Cell<i64>,
    reserved: Cell<i64>,
}

impl<P> Shelf<P> {
    pub fn new(limit: i64) -> Rc<Self> {
        Rc::new(Self {
            contents: RefCell::new(Contents {
                slots: Slots {
                    slots: Vec::new(),
                    vacant: Vec::new(),
                },
                order: Order::default(),
                used: 0,
                prioritized: 0,
                arrivals: 0,
            }),
            limit: Cell::new(limit),
            reserved: Cell::new(0),
        })
    }

    pub fn limit(&self) -> i64 {
        self.limit.get()
    }

    pub fn set_limit(&self, limit: i64) {
        self.limit.set(limit);
    }

    pub fn reserved(&self) -> &Cell<i64> {
        &self.reserved
    }

    pub fn used(&self) -> i64 {
        self.contents.borrow().used + self.reserved.get()
    }

    pub fn count(&self) -> usize {
        self.contents.borrow().slots.len()
    }

    pub fn prioritized(&self) -> i64 {
        self.contents.borrow().prioritized
    }

    fn trim(&self, needed: i64, attempts: u32, meter: &impl Meter) {
        let mut remaining = attempts;
        while remaining > 0 && self.is_crowded(needed) {
            remaining = match self.evict_oldest() {
                Eviction::Impossible => 0,
                Eviction::Refused => {
                    meter.count(Count::EvictFail);
                    0
                }
                Eviction::Evicted(slot) => {
                    if slot.hits == 0 {
                        meter.count(Count::EvictUnhit);
                    }
                    remaining - 1
                }
            };
        }
    }

    fn is_crowded(&self, needed: i64) -> bool {
        self.contents.borrow().used > self.limit.get() - self.reserved.get() - needed
    }

    fn evict_oldest(&self) -> Eviction<P> {
        self.contents.borrow_mut().evict_oldest()
    }
}

pub struct Cache<P> {
    shelf: Rc<Shelf<P>>,
    home: Rc<Home>,
    attempts: u32,
}

impl<P> Cache<P> {
    pub fn new(shelf: Rc<Shelf<P>>, attempts: u32) -> Self {
        Self {
            shelf,
            home: Rc::default(),
            attempts,
        }
    }

    pub fn shelf(&self) -> &Shelf<P> {
        &self.shelf
    }

    pub fn count(&self) -> usize {
        self.home.places.borrow().len()
    }

    pub fn probe(&self, page: PageId) -> Option<Item<P>> {
        let place = self.place(page)?;
        let mut contents = self.shelf.contents.borrow_mut();
        let slot = contents.slots.slot(place);
        slot.hits += 1;
        slot.item.clone()
    }

    pub fn find(
        &self,
        page: PageId,
        size: i64,
        touch: Touch,
        meter: &impl Meter,
    ) -> Option<Item<P>> {
        match self.place(page) {
            Some(place) => {
                let mut contents = self.shelf.contents.borrow_mut();
                match touch {
                    Touch::Quiet => {}
                    Touch::Hit => contents.hit(place),
                }
                contents.slots.slot(place).item.clone()
            }
            None => {
                self.shelf.trim(size, self.attempts, meter);
                let place = self.shelf.contents.borrow_mut().add(&self.home, page, size);
                self.home.places.borrow_mut().insert(page, place);
                None
            }
        }
    }

    pub fn fill(&self, page: PageId, item: Item<P>) {
        let earlier = self.place(page).and_then(|place| {
            let mut contents = self.shelf.contents.borrow_mut();
            contents.slots.slot(place).item.replace(item)
        });
        drop(earlier);
    }

    pub fn prioritize(&self, page: PageId) {
        if let Some(place) = self.place(page) {
            self.shelf
                .contents
                .borrow_mut()
                .prioritize(&self.home, place);
        }
    }

    pub fn flush_prioritized(&self) {
        self.shelf.contents.borrow_mut().welcome_back(&self.home);
    }

    pub fn clear(&self) {
        let places = self.home.places.take();
        let mut slots: Vec<Slot<P>> = {
            let mut contents = self.shelf.contents.borrow_mut();
            places
                .into_values()
                .map(|place| contents.reclaim(place))
                .collect()
        };
        self.home.prioritized.take();
        slots.sort_unstable_by_key(|slot| Reverse(slot.arrival));
        slots
            .iter()
            .filter_map(|slot| slot.item.as_ref())
            .for_each(|item| {
                item.writing.cancel();
                item.content.cancel();
            });
    }

    fn place(&self, page: PageId) -> Option<usize> {
        self.home.places.borrow().get(&page).copied()
    }
}
