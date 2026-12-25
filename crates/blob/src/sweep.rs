use std::{collections::BTreeSet, ops::RangeBounds};

use crustacean_core::{error::ErrorCode, interval::Interval};
use crustacean_runtime::fault::Fault;

use crate::boundary::{Action, Boundary, Change, Mutation, Update};

#[derive(Clone, Copy)]
enum Mark<'a> {
    Edge,
    Own(Action<'a>),
    ClearStart,
    ClearEnd,
}

#[derive(Clone, Copy)]
struct Event<'a> {
    key: &'a [u8],
    order: usize,
    mark: Mark<'a>,
}

pub struct Sweep<'m, 'a> {
    mutations: &'m [Mutation<'a>],
    events: Vec<Event<'a>>,
    next: usize,
    covering: BTreeSet<usize>,
}

fn is_inside(range: Interval, change: Change) -> bool {
    let holds = |key| range.begin() <= key && key < range.end();
    match change {
        Change::Set { key, .. } | Change::ClearKey(key) => holds(key),
        Change::ClearRange(cleared) => holds(cleared.begin()) && cleared.end() <= range.end(),
    }
}

impl<'m, 'a> Sweep<'m, 'a> {
    pub fn new(range: Interval<'a>, mutations: &'m [Mutation<'a>]) -> Result<Self, ErrorCode> {
        let mut events = Vec::with_capacity(mutations.len() * 2 + 2);
        let edge = |key| Event {
            key,
            order: 0,
            mark: Mark::Edge,
        };
        events.extend([edge(range.begin()), edge(range.end())]);
        mutations.iter().enumerate().for_each(|(order, mutation)| {
            let event = |key, mark| Event { key, order, mark };
            match mutation.change {
                Change::Set { key, value } => {
                    events.push(event(key, Mark::Own(Action::Set(value))))
                }
                Change::ClearKey(key) => events.push(event(key, Mark::Own(Action::Clear))),
                Change::ClearRange(cleared) => events.extend([
                    event(cleared.begin(), Mark::ClearStart),
                    event(cleared.end(), Mark::ClearEnd),
                ]),
            }
        });
        events.sort_by_key(|event| event.key);
        mutations
            .iter()
            .all(|mutation| is_inside(range, mutation.change))
            .then_some(Self {
                mutations,
                events,
                next: 0,
                covering: BTreeSet::new(),
            })
            .ok_or_else(|| Fault::violated("mutations stay within their granule").code)
    }

    fn step_over(&mut self, key: &[u8]) -> Vec<(usize, Action<'a>)> {
        let mut own = Vec::new();
        while let Some(event) = self.events.get(self.next).filter(|event| event.key == key) {
            match event.mark {
                Mark::Edge => {}
                Mark::Own(action) => own.push((event.order, action)),
                Mark::ClearStart => {
                    self.covering.insert(event.order);
                }
                Mark::ClearEnd => {
                    self.covering.remove(&event.order);
                }
            }
            self.next += 1;
        }
        own
    }

    fn cover(&self, boundary: &mut Boundary<'a>, orders: impl RangeBounds<usize>) {
        let clear = match boundary.is_clear() {
            true => None,
            false => self.covering.range(orders).next(),
        };
        if let Some(order) = clear {
            boundary.apply(self.update(*order, Action::Clear));
        }
    }

    fn update(&self, order: usize, action: Action<'a>) -> Update<'a> {
        Update {
            version: self.mutations[order].version,
            action,
        }
    }
}

impl<'a> Iterator for Sweep<'_, 'a> {
    type Item = Boundary<'a>;

    fn next(&mut self) -> Option<Boundary<'a>> {
        let key = self.events.get(self.next)?.key;
        let own = self.step_over(key);
        let mut boundary = Boundary::new(key);
        let rest = own.into_iter().fold(0, |since, (order, action)| {
            self.cover(&mut boundary, since..order);
            boundary.apply(self.update(order, action));
            order
        });
        self.cover(&mut boundary, rest..);
        boundary.cleared = self
            .covering
            .first()
            .map(|order| self.mutations[*order].version);
        Some(boundary)
    }
}
