use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashSet, VecDeque},
};

use crate::{
    allowance::{Allowance, Backlog, Release},
    table::Table,
    tag::Tag,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Released,
    Rejected,
}

#[derive(Debug)]
pub struct Dismissal<R> {
    pub request: R,
    pub waited: f64,
    pub verdict: Verdict,
}

struct Waiting<R> {
    request: R,
    count: u32,
    since: f64,
    sequence: u64,
}

impl<R> Waiting<R> {
    fn dismiss(self, verdict: Verdict, now: f64) -> Dismissal<R> {
        Dismissal {
            request: self.request,
            waited: now - self.since,
            verdict,
        }
    }
}

struct Queue<R> {
    allowance: Option<Allowance>,
    waiting: VecDeque<Waiting<R>>,
}

impl<R> Default for Queue<R> {
    fn default() -> Self {
        Self {
            allowance: None,
            waiting: VecDeque::new(),
        }
    }
}

enum Next {
    Finished,
    Resume { sequence: u64 },
}

#[derive(Clone, Copy, Debug)]
pub struct Round {
    pub release: Release,
    pub longest_wait: f64,
    pub now: f64,
}

impl<R> Queue<R> {
    fn set_rate(&mut self, rate: f64, release: Release, now: f64) {
        match &mut self.allowance {
            Some(allowance) => allowance.set_rate(rate, now),
            None => self.allowance = Some(Allowance::new(rate, release.window, now)),
        }
    }

    fn admits(&self, released: u32, count: u32, release: Release) -> bool {
        self.allowance
            .as_ref()
            .is_none_or(|allowance| allowance.admits(released.into(), count.into(), release))
    }

    fn is_overdue(&self, round: Round) -> bool {
        self.waiting
            .front()
            .is_some_and(|waiting| round.now - waiting.since > round.longest_wait)
    }

    fn serve(
        &mut self,
        released: &mut u32,
        rival: u64,
        round: Round,
        dismissed: &mut Vec<Dismissal<R>>,
    ) -> Next {
        let admitted = std::iter::from_fn(|| {
            let front = self.waiting.front()?;
            let is_next =
                self.admits(*released, front.count, round.release) && front.sequence < rival;
            let waiting = is_next.then(|| self.waiting.pop_front()).flatten()?;
            *released += waiting.count;
            Some(waiting.dismiss(Verdict::Released, round.now))
        });
        dismissed.extend(admitted);
        let front = self.waiting.front().map(|front| {
            (
                front.sequence,
                self.admits(*released, front.count, round.release),
            )
        });
        match front {
            None => Next::Finished,
            Some((sequence, true)) => Next::Resume { sequence },
            Some((_, false)) => {
                if self.is_overdue(round) {
                    dismissed.extend(self.reject(round.now));
                }
                Next::Finished
            }
        }
    }

    fn reject(&mut self, now: f64) -> impl Iterator<Item = Dismissal<R>> {
        self.waiting
            .drain(..)
            .map(move |waiting| waiting.dismiss(Verdict::Rejected, now))
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Turn {
    sequence: u64,
    place: usize,
}

struct Service<'a, R> {
    queue: &'a mut Queue<R>,
    released: u32,
}

impl<'a, R> Service<'a, R> {
    fn start(queue: &'a mut Queue<R>, round: Round) -> Self {
        queue
            .allowance
            .iter_mut()
            .for_each(|allowance| allowance.start_window(round.release, round.now));
        Self { queue, released: 0 }
    }

    fn turn(&self, place: usize) -> Option<Reverse<Turn>> {
        self.queue.waiting.front().map(|front| {
            Reverse(Turn {
                sequence: front.sequence,
                place,
            })
        })
    }

    fn finish(self, elapsed: f64, round: Round) {
        let backlog = match self.queue.waiting.is_empty() {
            true => Backlog::Empty,
            false => Backlog::Waiting,
        };
        self.queue.allowance.iter_mut().for_each(|allowance| {
            allowance.end_window(
                self.released.into(),
                backlog,
                elapsed,
                round.release,
                round.now,
            );
        });
    }
}

#[derive(Clone, Debug)]
pub struct Quota {
    pub tag: Tag,
    pub rate: f64,
}

pub struct TagGate<R> {
    queues: Table<Tag, Queue<R>>,
    release: Release,
    longest_wait: f64,
    arrivals: u64,
}

impl<R> TagGate<R> {
    pub fn new(release: Release, longest_wait: f64) -> Self {
        Self {
            queues: Table::default(),
            release,
            longest_wait,
            arrivals: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.queues.len()
    }

    pub fn is_empty(&self) -> bool {
        self.queues.is_empty()
    }

    pub fn update_rates(&mut self, quotas: &[Quota], now: f64) {
        let release = self.release;
        quotas.iter().for_each(|quota| {
            self.queues
                .get_or_insert_with(&quota.tag, Queue::default)
                .set_rate(quota.rate, release, now);
        });
        let limited: HashSet<&Tag> = quotas.iter().map(|quota| &quota.tag).collect();
        self.queues
            .entries_mut()
            .filter(|(tag, _)| !limited.contains(tag))
            .for_each(|(_, queue)| queue.allowance = None);
        self.queues
            .retain(|_, queue| queue.allowance.is_some() || !queue.waiting.is_empty());
    }

    pub fn admit(&mut self, tag: &Tag, count: u32, request: R, now: f64) {
        self.arrivals += 1;
        self.queues
            .get_or_insert_with(tag, Queue::default)
            .waiting
            .push_back(Waiting {
                request,
                count,
                since: now,
                sequence: self.arrivals,
            });
    }

    pub fn release(&mut self, elapsed: f64, now: f64) -> Vec<Dismissal<R>> {
        let round = Round {
            release: self.release,
            longest_wait: self.longest_wait,
            now,
        };
        let mut services: Vec<Service<'_, R>> = self
            .queues
            .entries_mut()
            .map(|(_, queue)| Service::start(queue, round))
            .collect();
        let mut turns: BinaryHeap<Reverse<Turn>> = services
            .iter()
            .enumerate()
            .filter_map(|(place, service)| service.turn(place))
            .collect();
        let mut dismissed = Vec::new();
        while let Some(Reverse(turn)) = turns.pop() {
            let rival = turns
                .peek()
                .map_or(u64::MAX, |Reverse(rival)| rival.sequence);
            let service = &mut services[turn.place];
            let next = service
                .queue
                .serve(&mut service.released, rival, round, &mut dismissed);
            match next {
                Next::Finished => {}
                Next::Resume { sequence } => turns.push(Reverse(Turn { sequence, ..turn })),
            }
        }
        services
            .into_iter()
            .for_each(|service| service.finish(elapsed, round));
        dismissed
    }
}

impl<R> Drop for TagGate<R> {
    fn drop(&mut self) {
        drop(self.queues.drain());
    }
}
