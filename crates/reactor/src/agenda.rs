use std::{cmp::Ordering, collections::BinaryHeap};

use crustacean_runtime::priority::Priority;

const SLACK: f64 = 1e-7;

pub type Work = Box<dyn FnOnce()>;

pub struct Task {
    pub priority: Priority,
    pub work: Work,
    rank: i64,
}

struct Timer {
    at: f64,
    task: Task,
}

impl Task {
    pub fn precedes(&self, Priority(priority): Priority) -> bool {
        self.rank > i64::from(priority) << 32
    }
}

impl PartialEq for Task {
    fn eq(&self, other: &Self) -> bool {
        self.rank == other.rank
    }
}

impl Eq for Task {}

impl PartialOrd for Task {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Task {
    fn cmp(&self, other: &Self) -> Ordering {
        self.rank.cmp(&other.rank)
    }
}

impl PartialEq for Timer {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Timer {}

impl PartialOrd for Timer {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Timer {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .at
            .total_cmp(&self.at)
            .then_with(|| self.task.cmp(&other.task))
    }
}

#[derive(Default)]
pub struct Agenda {
    issued: i64,
    ready: BinaryHeap<Task>,
    timers: BinaryHeap<Timer>,
}

impl Agenda {
    fn task(&mut self, priority: Priority, work: Work) -> Task {
        self.issued += 1;
        let Priority(level) = priority;
        Task {
            priority,
            work,
            rank: (i64::from(level) << 32) - self.issued,
        }
    }

    pub fn add(&mut self, priority: Priority, work: Work) {
        let task = self.task(priority, work);
        self.ready.push(task);
    }

    pub fn add_at(&mut self, at: f64, priority: Priority, work: Work) {
        let task = self.task(priority, work);
        self.timers.push(Timer { at, task });
    }

    pub fn advance(&mut self, now: f64) {
        while let Some(timer) = self.timers.peek().filter(|timer| timer.at <= now + SLACK) {
            debug_assert!(timer.at.is_finite());
            self.ready.extend(self.timers.pop().map(|timer| timer.task));
        }
    }

    pub fn next(&mut self) -> Option<Task> {
        self.ready.pop()
    }

    pub fn first(&self) -> Option<&Task> {
        self.ready.peek()
    }

    pub fn next_timer(&self) -> Option<f64> {
        self.timers.peek().map(|timer| timer.at)
    }

    pub fn clear(&mut self) -> Self {
        std::mem::take(self)
    }
}
