use std::{cell::RefCell, rc::Rc};

use crustacean_redwood_pager::{
    faults,
    turns::{Rank, Traffic, Turn, Turns},
};
use crustacean_runtime::eventual::Eventual;

const WEIGHTS: [i32; 4] = [32, 8, 2, 1];

#[derive(Default)]
struct Model {
    concurrency: i32,
    available: i32,
    running: [i32; 4],
    waiting: [Vec<usize>; 4],
    order: Vec<usize>,
    cursor: Option<usize>,
    granted: Vec<usize>,
}

impl Model {
    fn new(concurrency: i32) -> Self {
        Self {
            concurrency,
            available: concurrency,
            ..Self::default()
        }
    }

    fn capacity(&self, rank: usize) -> i32 {
        let total: i32 = self.order.iter().map(|rank| WEIGHTS[*rank]).sum();
        (WEIGHTS[rank] as f32 / total as f32 * self.concurrency as f32).ceil() as i32
    }

    fn grant(&mut self, rank: usize, ticket: usize) {
        self.running[rank] += 1;
        self.available -= 1;
        self.granted.push(ticket);
    }

    fn take(&mut self, rank: usize, ticket: usize) {
        let opening = self.waiting[rank].is_empty();
        if opening {
            self.order.push(rank);
        }
        let room = self.available > 0 && self.running[rank] < self.capacity(rank);
        match opening && room {
            true => {
                self.order.pop();
                self.grant(rank, ticket);
            }
            false => self.waiting[rank].push(ticket),
        }
    }

    fn release(&mut self, rank: usize) {
        self.running[rank] -= 1;
        self.available += 1;
        while self.available > 0 && !self.order.is_empty() {
            let mut place = self.cursor.unwrap_or(0);
            while self.running[self.order[place]] >= self.capacity(self.order[place]) {
                place = (place + 1) % self.order.len();
            }
            let rank = self.order[place];
            let ticket = self.waiting[rank].remove(0);
            self.cursor = Some(place);
            if self.waiting[rank].is_empty() {
                self.order.remove(place);
                self.cursor = (place < self.order.len()).then_some(place);
            }
            self.grant(rank, ticket);
        }
    }
}

struct Holder {
    ticket: usize,
    rank: usize,
    turn: Turn,
}

fn next(state: &mut u64) -> usize {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    (*state >> 33) as usize
}

fn compare(seed: u64, concurrency: i32) {
    let turns = Turns::new(concurrency, &WEIGHTS);
    let mut model = Model::new(concurrency);
    let holders = Rc::new(RefCell::new(Vec::<Holder>::new()));
    let granted = Rc::new(RefCell::new(Vec::new()));
    let mut takers: Vec<Eventual<()>> = Vec::new();
    let mut state = seed;
    (0..2000).for_each(|ticket| {
        let roll = next(&mut state);
        let held = holders.borrow().len();
        match roll.is_multiple_of(2) && held > 0 {
            true => {
                let holder = holders.borrow_mut().remove(roll / 2 % held);
                model.release(holder.rank);
                drop(holder.turn);
            }
            false => {
                let rank = roll / 2 % WEIGHTS.len();
                model.take(rank, ticket);
                let (turns, holders, granted) = (turns.clone(), holders.clone(), granted.clone());
                takers.push(Eventual::launch(async move {
                    let turn = turns.take(Rank(rank)).await?;
                    granted.borrow_mut().push(ticket);
                    holders.borrow_mut().push(Holder { ticket, rank, turn });
                    Ok(())
                }));
            }
        }
        assert_eq!(*granted.borrow(), model.granted);
        (0..WEIGHTS.len()).for_each(|rank| {
            assert_eq!(
                turns.traffic_at(Rank(rank)),
                Traffic {
                    running: model.running[rank],
                    waiting: model.waiting[rank].len() as i32,
                }
            );
        });
        assert_eq!(turns.traffic().running, concurrency - model.available);
    });
    assert!(holders.borrow().iter().all(|holder| holder.ticket < 2000));
}

#[test]
fn turns_follow_the_weighted_schedule() {
    (1..40).for_each(|seed| compare(seed * 0x9e37_79b9, (seed % 17 + 1) as i32));
}

#[test]
fn a_halted_lock_admits_nobody_and_dismissal_fails_the_waiters() {
    let turns = Turns::new(1, &WEIGHTS);
    let first = Eventual::launch(turns.clone().take(Rank::LOWEST));
    let second = Eventual::launch(turns.clone().take(Rank::HIGHEST));
    turns.halt();
    drop(first);
    assert!(!second.is_settled());
    assert_eq!(
        turns.traffic(),
        Traffic {
            running: 0,
            waiting: 1,
        }
    );
    turns.dismiss();
    assert_eq!(
        second.outcome().map(|outcome| outcome.as_ref().err()),
        Some(Some(&faults::BROKEN_PROMISE))
    );
}

#[test]
fn a_dismissed_lock_refuses_everybody() {
    let turns = Turns::new(1, &WEIGHTS);
    let first = Eventual::launch(turns.clone().take(Rank::LOWEST));
    let waiting = Eventual::launch(turns.clone().take(Rank::LOWEST));
    turns.dismiss();
    let late = Eventual::launch(turns.clone().take(Rank::HIGHEST));
    [waiting, late].into_iter().for_each(|refused| {
        assert_eq!(
            refused.outcome().map(|outcome| outcome.as_ref().err()),
            Some(Some(&faults::BROKEN_PROMISE))
        );
    });
    assert_eq!(turns.traffic().waiting, 0);
    drop(first);
    assert_eq!(turns.traffic().running, 0);
}
