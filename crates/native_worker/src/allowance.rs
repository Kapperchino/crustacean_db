use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use crustacean_runtime::{fault::Fault, promise::Promise};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Queued,
    Granted,
    Settled,
}

struct Taker {
    amount: i64,
    stage: Cell<Stage>,
    turn: Promise<()>,
}

pub struct Allowance {
    permits: i64,
    active: Cell<i64>,
    takers: RefCell<VecDeque<Rc<Taker>>>,
}

struct Waiting {
    allowance: Rc<Allowance>,
    taker: Rc<Taker>,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        match self.taker.stage.replace(Stage::Settled) {
            Stage::Queued => {
                let mut takers = self.allowance.takers.borrow_mut();
                takers.retain(|taker| !Rc::ptr_eq(taker, &self.taker));
            }
            Stage::Granted => self.allowance.give_back(self.taker.amount),
            Stage::Settled => {}
        }
    }
}

impl Allowance {
    pub fn of(permits: i64) -> Rc<Self> {
        Rc::new(Self {
            permits,
            active: Cell::default(),
            takers: RefCell::default(),
        })
    }

    pub fn active(&self) -> i64 {
        self.active.get()
    }

    pub fn waiting(&self) -> usize {
        self.takers.borrow().len()
    }

    pub fn available(&self) -> i64 {
        self.permits - self.active.get()
    }

    fn admits(&self, amount: i64) -> bool {
        self.active.get() == 0 || self.active.get() + amount <= self.permits
    }

    fn queue(self: &Rc<Self>, amount: i64) -> Waiting {
        let taker = Rc::new(Taker {
            amount,
            stage: Cell::new(Stage::Queued),
            turn: Promise::default(),
        });
        self.takers.borrow_mut().push_back(taker.clone());
        Waiting {
            allowance: self.clone(),
            taker,
        }
    }

    pub async fn take(self: Rc<Self>, amount: i64) -> Result<(), Fault> {
        match self.admits(amount) {
            true => {
                self.active.update(|active| active + amount);
                Ok(())
            }
            false => {
                let waiting = self.queue(amount);
                waiting.taker.turn.promised().await?;
                waiting.taker.stage.set(Stage::Settled);
                Ok(())
            }
        }
    }

    pub fn give_back(&self, amount: i64) {
        self.active.update(|active| active - amount);
        std::iter::from_fn(|| self.next_admitted()).for_each(|taker| {
            taker.stage.set(Stage::Granted);
            taker.turn.settle(Ok(()));
        });
    }

    fn next_admitted(&self) -> Option<Rc<Taker>> {
        let mut takers = self.takers.borrow_mut();
        let amount = takers.front()?.amount;
        let is_admitted = self.admits(amount);
        let admitted = takers.pop_front_if(|_| is_admitted)?;
        self.active.update(|active| active + amount);
        Some(admitted)
    }
}

#[cfg(test)]
mod tests {
    use futures::{FutureExt, executor::block_on};

    use super::*;

    #[test]
    fn takers_are_served_in_their_order_and_leavers_give_back() {
        let allowance = Allowance::of(10);
        block_on(allowance.clone().take(8)).unwrap();
        let mut first = allowance.clone().take(6).boxed_local();
        let mut second = allowance.clone().take(3).boxed_local();
        assert!((&mut first).now_or_never().is_none());
        assert!((&mut second).now_or_never().is_none());
        assert_eq!((allowance.waiting(), allowance.available()), (2, 2));
        allowance.give_back(8);
        assert_eq!((allowance.waiting(), allowance.active()), (0, 9));
        drop(first);
        assert_eq!(allowance.active(), 3);
        block_on(second).unwrap();
        allowance.give_back(3);
        assert_eq!(allowance.available(), 10);
    }

    #[test]
    fn who_fits_does_not_wait_behind_a_larger_taker() {
        let allowance = Allowance::of(10);
        block_on(allowance.clone().take(8)).unwrap();
        let mut large = allowance.clone().take(6).boxed_local();
        assert!((&mut large).now_or_never().is_none());
        block_on(allowance.clone().take(1)).unwrap();
        assert_eq!((allowance.waiting(), allowance.active()), (1, 9));
        drop(large);
        assert_eq!((allowance.waiting(), allowance.active()), (0, 9));
    }

    #[test]
    fn too_large_an_amount_goes_alone() {
        let allowance = Allowance::of(10);
        block_on(allowance.clone().take(50)).unwrap();
        let waiting = allowance.clone().take(1).boxed_local();
        assert_eq!(waiting.now_or_never(), None);
        assert_eq!(allowance.waiting(), 0);
        allowance.give_back(50);
        assert_eq!(allowance.available(), 10);
    }
}
