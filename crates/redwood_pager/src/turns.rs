use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_runtime::{
    eventual::{Eventual, Settler},
    fault::Fault,
};

use crate::faults;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rank(pub usize);

impl Rank {
    pub const LOWEST: Self = Self(0);
    pub const LEAF: Self = Self(1);
    pub const HIGHEST: Self = Self(3);

    pub fn capped(self) -> Self {
        Self(self.0.min(Self::HIGHEST.0))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Traffic {
    pub running: i32,
    pub waiting: i32,
}

struct Line {
    weight: i32,
    running: i32,
    waiting: VecDeque<Settler<Turn>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Service {
    Resting,
    Serving,
    Halted,
    Dismissed,
}

struct Board {
    concurrency: i32,
    available: i32,
    waiting: i32,
    pending_weight: i32,
    lines: Vec<Line>,
    occupied: Vec<usize>,
    next: Option<usize>,
    service: Service,
}

impl Board {
    fn capacity(&self, line: usize) -> i32 {
        let share = self.lines[line].weight as f32 / self.pending_weight as f32;
        (share * self.concurrency as f32).ceil() as i32
    }

    fn has_room(&self, line: usize) -> bool {
        self.available > 0 && self.lines[line].running < self.capacity(line)
    }

    fn start(&mut self, line: usize) {
        self.lines[line].running += 1;
        self.available -= 1;
    }

    fn finish(&mut self, line: usize) {
        self.lines[line].running -= 1;
        self.available += 1;
    }

    fn arrive(&mut self, line: usize) -> Arrival {
        match self.service {
            Service::Dismissed => Arrival::Refused,
            Service::Resting | Service::Serving | Service::Halted => self.join(line),
        }
    }

    fn join(&mut self, line: usize) -> Arrival {
        let opening = self.lines[line].waiting.is_empty();
        if opening {
            self.pending_weight += self.lines[line].weight;
        }
        match opening && self.has_room(line) {
            true => {
                self.pending_weight -= self.lines[line].weight;
                self.start(line);
                Arrival::Admitted
            }
            false => {
                if opening {
                    self.occupied.push(line);
                }
                let admission = Settler::default();
                let eventual = admission.eventual();
                self.lines[line].waiting.push_back(admission);
                self.waiting += 1;
                Arrival::Queued(eventual)
            }
        }
    }

    fn advance(&mut self, place: usize) -> usize {
        let after = place + 1;
        self.next = (after < self.occupied.len()).then_some(after);
        self.next.unwrap_or(0)
    }

    fn next_place(&mut self) -> usize {
        let mut place = self.next.unwrap_or(0);
        while self.lines[self.occupied[place]].running >= self.capacity(self.occupied[place]) {
            place = self.advance(place);
        }
        self.next = Some(place);
        place
    }

    fn dismiss(&mut self) -> Vec<Settler<Turn>> {
        self.service = Service::Dismissed;
        self.waiting = 0;
        self.occupied.clear();
        self.next = None;
        self.lines
            .iter_mut()
            .flat_map(|line| std::mem::take(&mut line.waiting))
            .collect()
    }

    fn admit(&mut self) -> Option<Admission> {
        (self.available > 0 && self.waiting > 0).then_some(())?;
        let place = self.next_place();
        let line = self.occupied[place];
        let settler = self.lines[line].waiting.pop_front()?;
        if self.lines[line].waiting.is_empty() {
            self.occupied.remove(place);
            self.next = (place < self.occupied.len()).then_some(place);
            self.pending_weight -= self.lines[line].weight;
        }
        self.waiting -= 1;
        Some(Admission { line, settler })
    }
}

enum Arrival {
    Admitted,
    Queued(Eventual<Turn>),
    Refused,
}

struct Admission {
    line: usize,
    settler: Settler<Turn>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Standing {
    Offered,
    Counted,
}

struct Holding {
    turns: Rc<Turns>,
    line: usize,
    standing: Cell<Standing>,
}

impl Drop for Holding {
    fn drop(&mut self) {
        if let Standing::Counted = self.standing.get() {
            self.turns.finish(self.line);
        }
    }
}

#[derive(Clone)]
pub struct Turn(Rc<Holding>);

impl Turn {
    fn new(turns: &Rc<Turns>, line: usize, standing: Standing) -> Self {
        Self(Rc::new(Holding {
            turns: turns.clone(),
            line,
            standing: Cell::new(standing),
        }))
    }
}

pub struct Turns(RefCell<Board>);

impl Turns {
    pub fn new(concurrency: i32, weights: &[i32]) -> Rc<Self> {
        let lines = weights
            .iter()
            .map(|weight| Line {
                weight: *weight,
                running: 0,
                waiting: VecDeque::new(),
            })
            .collect();
        Rc::new(Self(RefCell::new(Board {
            concurrency,
            available: concurrency,
            waiting: 0,
            pending_weight: 0,
            lines,
            occupied: Vec::new(),
            next: None,
            service: Service::Resting,
        })))
    }

    pub async fn take(self: Rc<Self>, rank: Rank) -> Result<Turn, Fault> {
        let arrival = self.0.borrow_mut().arrive(rank.0);
        match arrival {
            Arrival::Admitted => Ok(Turn::new(&self, rank.0, Standing::Counted)),
            Arrival::Queued(eventual) => {
                drop(self);
                eventual.await
            }
            Arrival::Refused => Err(faults::BROKEN_PROMISE),
        }
    }

    pub fn halt(&self) {
        let mut board = self.0.borrow_mut();
        board.service = Service::Halted;
        board.available -= board.concurrency;
        board.concurrency = 0;
        board.occupied.clear();
        board.next = None;
    }

    pub fn dismiss(&self) {
        let dismissed = self.0.borrow_mut().dismiss();
        dismissed
            .into_iter()
            .for_each(|settler| settler.settle(Err(faults::BROKEN_PROMISE)));
    }

    pub fn ranks(&self) -> usize {
        self.0.borrow().lines.len()
    }

    pub fn traffic(&self) -> Traffic {
        let board = self.0.borrow();
        Traffic {
            running: board.concurrency - board.available,
            waiting: board.waiting,
        }
    }

    pub fn traffic_at(&self, rank: Rank) -> Traffic {
        let board = self.0.borrow();
        let line = &board.lines[rank.0];
        Traffic {
            running: line.running,
            waiting: line.waiting.len() as i32,
        }
    }

    fn finish(self: &Rc<Self>, line: usize) {
        self.0.borrow_mut().finish(line);
        if self.enter(Service::Resting, Service::Serving) {
            while let Some(admission) = self.admit() {
                self.welcome(admission);
            }
            self.enter(Service::Serving, Service::Resting);
        }
    }

    fn admit(&self) -> Option<Admission> {
        self.0.borrow_mut().admit()
    }

    fn enter(&self, from: Service, to: Service) -> bool {
        let mut board = self.0.borrow_mut();
        let entered = board.service == from;
        if entered {
            board.service = to;
        }
        entered
    }

    fn welcome(self: &Rc<Self>, admission: Admission) {
        let turn = Turn::new(self, admission.line, Standing::Offered);
        admission.settler.settle(Ok(turn.clone()));
        let mut board = self.0.borrow_mut();
        if let Service::Serving = board.service {
            board.start(admission.line);
            turn.0.standing.set(Standing::Counted);
        }
    }
}

impl Drop for Turns {
    fn drop(&mut self) {
        self.dismiss();
    }
}
