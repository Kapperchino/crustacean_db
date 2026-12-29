use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, channel::oneshot};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lane {
    Eager,
    Fetch,
    Low,
    Normal,
    High,
}

const WEIGHTS: [u32; 5] = [120, 10, 20, 40, 60];

impl From<i32> for Lane {
    fn from(kind: i32) -> Self {
        match kind {
            ..=0 => Self::Eager,
            1 => Self::Fetch,
            2 => Self::Low,
            3 => Self::Normal,
            _ => Self::High,
        }
    }
}

type Ticket = oneshot::Sender<Entry>;

#[derive(Default)]
struct Queue {
    inside: usize,
    waiting: VecDeque<Ticket>,
}

pub struct Turnstile {
    places: usize,
    inside: Cell<usize>,
    lanes: RefCell<[Queue; 5]>,
    turn: Cell<usize>,
}

pub struct Entry {
    turnstile: Rc<Turnstile>,
    lane: usize,
}

struct Admitted {
    ticket: Ticket,
    entry: Entry,
}

impl Drop for Entry {
    fn drop(&mut self) {
        self.turnstile.leave(self.lane);
    }
}

fn share(lanes: &[Queue; 5], lane: usize, places: usize) -> usize {
    let weights = lanes.iter().zip(WEIGHTS);
    let wanted = weights.filter(|(queue, _)| !queue.waiting.is_empty());
    let total: u32 = wanted.map(|(_, weight)| weight).sum();
    (WEIGHTS[lane] as usize * places).div_ceil(total.max(1) as usize)
}

impl Turnstile {
    pub fn new(places: usize) -> Rc<Self> {
        Rc::new(Self {
            places,
            inside: Cell::default(),
            lanes: RefCell::default(),
            turn: Cell::default(),
        })
    }

    pub fn inside(&self) -> usize {
        self.inside.get()
    }

    pub fn waiting(&self) -> usize {
        let lanes = self.lanes.borrow();
        lanes.iter().map(|queue| queue.waiting.len()).sum()
    }

    pub fn enter(self: &Rc<Self>, lane: Lane) -> Operation<Entry> {
        let (ticket, admitted) = oneshot::channel();
        self.lanes.borrow_mut()[lane as usize]
            .waiting
            .push_back(ticket);
        self.admit();
        admitted
            .map(|entry| entry.map_err(|_| Fault::CANCELLED))
            .boxed_local()
    }

    fn admit(self: &Rc<Self>) {
        while let Some(Admitted { ticket, entry }) = self.next() {
            drop(ticket.send(entry));
        }
    }

    fn next(self: &Rc<Self>) -> Option<Admitted> {
        let free = self.places.checked_sub(self.inside.get() + 1);
        let mut lanes = self.lanes.borrow_mut();
        let turn = self.turn.get();
        let mut order = free.into_iter().flat_map(|_| 0..WEIGHTS.len());
        let lane = order.find_map(|step| {
            let lane = (turn + step) % WEIGHTS.len();
            let queue = &lanes[lane];
            let has_room = queue.inside < share(&lanes, lane, self.places);
            (has_room && !queue.waiting.is_empty()).then_some(lane)
        })?;
        let ticket = lanes[lane].waiting.pop_front()?;
        lanes[lane].inside += 1;
        self.inside.update(|inside| inside + 1);
        self.turn.set(lane + 1);
        Some(Admitted {
            ticket,
            entry: Entry {
                turnstile: self.clone(),
                lane,
            },
        })
    }

    fn leave(self: &Rc<Self>, lane: usize) {
        self.lanes.borrow_mut()[lane].inside -= 1;
        self.inside.update(|inside| inside - 1);
        self.admit();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entered(waiting: &mut [Operation<Entry>]) -> Vec<Option<Entry>> {
        let entries = waiting.iter_mut();
        entries
            .map(|entry| entry.now_or_never().map(|entry| entry.unwrap()))
            .collect()
    }

    #[test]
    fn a_full_turnstile_admits_the_next_one_when_somebody_leaves() {
        let turnstile = Turnstile::new(1);
        let mut waiting = [Lane::Normal, Lane::Normal].map(|lane| turnstile.enter(lane));
        let mut inside = entered(&mut waiting[..1]);
        assert!(inside[0].is_some());
        assert_eq!((turnstile.inside(), turnstile.waiting()), (1, 1));
        inside.clear();
        assert!(entered(&mut waiting[1..])[0].is_some());
        assert_eq!((turnstile.inside(), turnstile.waiting()), (0, 0));
    }

    #[test]
    fn whoever_gives_up_waiting_takes_no_place() {
        let turnstile = Turnstile::new(1);
        let first = turnstile.enter(Lane::Normal).now_or_never();
        drop(turnstile.enter(Lane::High));
        let mut third = [turnstile.enter(Lane::Low)];
        drop(first);
        let inside = entered(&mut third);
        assert!(inside[0].is_some());
        assert_eq!((turnstile.inside(), turnstile.waiting()), (1, 0));
    }

    #[test]
    fn lanes_share_the_places_by_weight() {
        let turnstile = Turnstile::new(10);
        let full: Vec<_> = (0..10)
            .map(|_| turnstile.enter(Lane::Eager).now_or_never())
            .collect();
        let mut fetches: Vec<_> = (0..20).map(|_| turnstile.enter(Lane::Fetch)).collect();
        let mut normal: Vec<_> = (0..20).map(|_| turnstile.enter(Lane::Normal)).collect();
        drop(full);
        let fetching = entered(&mut fetches).iter().flatten().count();
        let reading = entered(&mut normal).iter().flatten().count();
        assert_eq!((fetching, reading), (2, 8));
    }
}
