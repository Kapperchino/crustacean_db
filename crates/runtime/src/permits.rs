use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use crate::{
    fault::Fault,
    host::Host,
    priority::Priority,
    promise::{Promise, Promised},
};

struct Taker {
    ticket: u64,
    amount: i64,
    granted: Promise<()>,
}

struct State {
    active: i64,
    tickets: u64,
    takers: VecDeque<Taker>,
}

pub struct Permits<H: Host> {
    host: H,
    total: i64,
    state: RefCell<State>,
}

pub struct Permit<H: Host> {
    permits: Rc<Permits<H>>,
    ticket: u64,
    amount: i64,
}

enum Turn {
    Immediate,
    Queued(Promised<()>),
}

impl State {
    fn has_room(&self, amount: i64, total: i64) -> bool {
        self.active == 0 || self.active + amount <= total
    }

    fn next_granted(&mut self, total: i64) -> Option<Promise<()>> {
        let amount = self.takers.front()?.amount;
        self.has_room(amount, total).then_some(())?;
        self.active += amount;
        self.takers.pop_front().map(|taker| taker.granted)
    }
}

impl<H: Host> Permits<H> {
    pub fn new(host: H, total: i64) -> Rc<Self> {
        Rc::new(Self {
            host,
            total,
            state: RefCell::new(State {
                active: 0,
                tickets: 0,
                takers: VecDeque::new(),
            }),
        })
    }

    pub fn active(&self) -> i64 {
        self.state.borrow().active
    }

    pub fn waiting(&self) -> usize {
        self.state.borrow().takers.len()
    }

    pub async fn take(self: Rc<Self>, amount: i64, priority: Priority) -> Result<Permit<H>, Fault> {
        let host = self.host.clone();
        let (permit, turn) = self.claim(amount);
        match turn {
            Turn::Immediate => {
                if let Some(rest) = host.give_way(priority) {
                    rest.await?;
                }
            }
            Turn::Queued(granted) => {
                granted.await?;
                host.hand_over(priority).await?;
            }
        }
        Ok(permit)
    }

    pub fn release(&self, amount: i64) {
        self.state.borrow_mut().active -= amount;
        self.grant_all();
    }

    fn claim(self: Rc<Self>, amount: i64) -> (Permit<H>, Turn) {
        let mut state = self.state.borrow_mut();
        state.tickets += 1;
        let ticket = state.tickets;
        let turn = match state.has_room(amount, self.total) {
            true => {
                state.active += amount;
                Turn::Immediate
            }
            false => {
                let granted = Promise::default();
                let turn = Turn::Queued(granted.promised());
                state.takers.push_back(Taker {
                    ticket,
                    amount,
                    granted,
                });
                turn
            }
        };
        drop(state);
        let permit = Permit {
            permits: self,
            ticket,
            amount,
        };
        (permit, turn)
    }

    fn give_back(&self, ticket: u64, amount: i64) {
        let mut state = self.state.borrow_mut();
        let queued = state.takers.len();
        state.takers.retain(|taker| taker.ticket != ticket);
        if state.takers.len() == queued {
            state.active -= amount;
        }
        drop(state);
        self.grant_all();
    }

    fn grant_all(&self) {
        while let Some(granted) = self.grant_next() {
            granted.settle(Ok(()));
        }
    }

    fn grant_next(&self) -> Option<Promise<()>> {
        self.state.borrow_mut().next_granted(self.total)
    }
}

impl<H: Host> Permit<H> {
    pub fn leave(&mut self, amount: i64) -> Result<(), Fault> {
        match amount <= self.amount {
            true => {
                self.amount -= amount;
                Ok(())
            }
            false => Err(Fault::violated("a permit covers what is left behind")),
        }
    }
}

impl<H: Host> Drop for Permit<H> {
    fn drop(&mut self) {
        self.permits.give_back(self.ticket, self.amount);
    }
}
