use std::ops::Range;

use crustacean_runtime::host::Host;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lap {
    First,
    Later,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pair {
    pub best: usize,
    pub next: usize,
}

impl Pair {
    pub fn drawn(host: &impl Host, best: usize, size: usize) -> Self {
        let others: Range<i64> = 0..(size as i64 - 1).max(1);
        let other = host.between(others) as usize;
        Self {
            best,
            next: match other >= best {
                true => other + 1,
                false => other,
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rota {
    size: usize,
    best: usize,
    start: usize,
    next: usize,
    lap: Lap,
}

impl Rota {
    pub fn new(size: usize, Pair { best, next }: Pair) -> Self {
        Self {
            size,
            best,
            start: next,
            next,
            lap: Lap::First,
        }
    }

    pub fn lap(&self) -> Lap {
        self.lap
    }

    fn distance_to(&self, member: usize) -> usize {
        (member + self.size - self.start) % self.size
    }

    pub fn candidate(&self) -> usize {
        let is_before_best = self.distance_to(self.next) <= self.distance_to(self.best);
        match (self.next == self.start, is_before_best) {
            (true, _) => self.best,
            (false, true) => (self.next + self.size - 1) % self.size,
            (false, false) => self.next,
        }
    }

    pub fn advance(&mut self) {
        self.next = (self.next + 1) % self.size;
        if self.next == self.start {
            self.lap = Lap::Later;
        }
    }

    pub fn find(&mut self, is_suitable: impl Fn(usize) -> bool) -> Option<usize> {
        (0..self.size).find_map(|_| {
            let candidate = Some(self.candidate()).filter(|member| is_suitable(*member));
            if candidate.is_none() {
                self.advance();
            }
            candidate
        })
    }
}
