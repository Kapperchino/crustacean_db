use std::{cell::RefCell, rc::Rc};

use crustacean_core::smoother::{greater, lesser};
use crustacean_runtime::{eventual::Eventual, host::Host, priority::Priority};

use crate::rules::Rules;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Basis {
    Processor,
    Requests,
}

struct Share {
    size: f64,
    reach: f64,
    load: i64,
    noted_at: f64,
}

struct Book {
    basis: Basis,
    rules: Rules,
    shares: Vec<Share>,
}

impl Book {
    fn load(&self, share: &Share) -> f64 {
        let load = match self.basis {
            Basis::Requests => share.load / self.rules.load_precision,
            Basis::Processor => share.load % self.rules.load_precision,
        };
        load as f64
    }

    fn least_load(&self) -> f64 {
        let each = match self.basis {
            Basis::Requests => self.rules.least_requests,
            Basis::Processor => self.rules.load_precision as f64 * self.rules.least_load,
        };
        each * self.shares.len() as f64
    }

    fn is_current(&self, now: f64) -> bool {
        let longest = self.rules.shares_interval / 2.0;
        let mut shares = self.shares.iter();
        shares.all(|share| now - share.noted_at <= longest)
    }

    fn renew(&mut self, now: f64) {
        let total = self.shares.iter().map(|share| self.load(share)).sum();
        if self.is_current(now) && total >= self.least_load() {
            self.shift(total);
        }
    }

    fn shift(&mut self, total: f64) {
        let (rules, count) = (self.rules, self.shares.len() as f64);
        let shifted = |share: &Share| {
            let excess = 1.0 / count - self.load(share) / total;
            let size = excess.mul_add(rules.largest_share_change, share.size);
            let size = greater(size, 1.0 / (rules.largest_share * count));
            lesser(size, rules.largest_share / count)
        };
        let sizes: Vec<f64> = self.shares.iter().map(shifted).collect();
        let sum = sizes.iter().fold(0.0, |sum, size| sum + size);
        let mut reach = 0.0;
        for (share, size) in self.shares.iter_mut().zip(sizes) {
            share.size = size / sum;
            reach += share.size;
            share.reach = reach;
        }
        if let Some(last) = self.shares.last_mut() {
            last.reach = 1.0;
        }
    }
}

pub struct Shares {
    book: Rc<RefCell<Book>>,
    renewal: Option<Eventual<()>>,
}

impl Shares {
    pub fn new(host: impl Host, rules: Rules, basis: Basis, count: usize) -> Self {
        let share = |member: usize| Share {
            size: 1.0 / count as f64,
            reach: (member as f64 + 1.0) / count as f64,
            load: -1,
            noted_at: 0.0,
        };
        let book = Rc::new(RefCell::new(Book {
            basis,
            rules,
            shares: (0..count).map(share).collect(),
        }));
        let renewed = book.clone();
        let renewal = (count > 0).then(|| {
            Eventual::launch(async move {
                loop {
                    let interval = rules.shares_interval;
                    host.pause(interval, Priority::DEFAULT_DELAY).await?;
                    renewed.borrow_mut().renew(host.now());
                }
            })
        });
        Self { book, renewal }
    }

    pub fn draw(&self, host: &impl Host) -> usize {
        let drawn = host.uniform();
        let shares = &self.book.borrow().shares;
        shares.partition_point(|share| share.reach < drawn)
    }

    pub fn note(&self, member: usize, load: i64, now: f64) {
        let mut book = self.book.borrow_mut();
        if let Some(share) = book.shares.get_mut(member) {
            share.load = load;
            share.noted_at = now;
        }
    }

    pub fn sizes(&self) -> Vec<f64> {
        let book = self.book.borrow();
        book.shares.iter().map(|share| share.size).collect()
    }
}

impl Drop for Shares {
    fn drop(&mut self) {
        self.renewal.iter().for_each(Eventual::cancel);
    }
}
