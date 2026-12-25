use std::{cmp::Reverse, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_core::key::KeyRange;

use crate::{
    identity::Id,
    urgency::{Appetite, Cause, Claims, Motive, Priorities, Urgency},
};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Moment(pub f64);

impl Eq for Moment {}

impl PartialOrd for Moment {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Moment {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

#[derive(Debug)]
pub struct Restored {
    pub mover: Id,
    pub sources: Rc<[Id]>,
    pub primary: Rc<[Id]>,
    pub remote: Rc<[Id]>,
    pub description: String,
}

#[derive(Clone, Debug)]
pub enum Task {
    Relocate,
    Resume(Rc<Restored>),
    Abandon,
}

#[derive(Clone, Debug)]
pub struct Order {
    pub keys: KeyRange,
    pub urgency: Urgency,
    pub task: Task,
    pub mover: Id,
    pub cause: Cause,
    pub motive: Motive,
    pub trace: Id,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hold {
    Revocable,
    Committed,
}

#[derive(Clone, Debug)]
pub struct Relocation {
    pub keys: KeyRange,
    pub urgency: Urgency,
    pub claims: Claims,
    pub cause: Cause,
    pub motive: Motive,
    pub start: Moment,
    pub trace: Id,
    pub mover: Id,
    pub work: i32,
    pub sources: Rc<[Id]>,
    pub complete_sources: Rc<[Id]>,
    pub destinations: Vec<Id>,
    pub appetite: Appetite,
    pub hold: Hold,
    pub restored: Option<Rc<Restored>>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Rank {
    urgency: Reverse<Urgency>,
    start: Moment,
    trace: Reverse<Id>,
    begin: Bytes,
    end: Bytes,
}

impl Relocation {
    pub fn new(order: &Order, priorities: &Priorities, start: Moment) -> Self {
        let restored = match &order.task {
            Task::Resume(restored) => Some(restored.clone()),
            Task::Relocate | Task::Abandon => None,
        };
        Self {
            keys: order.keys.clone(),
            urgency: order.urgency,
            claims: priorities.claims(order.urgency),
            cause: order.cause,
            motive: order.motive,
            start,
            trace: order.trace,
            mover: order.mover,
            work: 0,
            sources: restored
                .as_ref()
                .map_or_else(|| Rc::from([]), |restored| restored.sources.clone()),
            complete_sources: Rc::from([]),
            destinations: Vec::new(),
            appetite: order.motive.appetite(),
            hold: Hold::Revocable,
            restored,
        }
    }

    pub fn rank(&self) -> Rank {
        Rank {
            urgency: Reverse(self.urgency),
            start: self.start,
            trace: Reverse(self.trace),
            begin: self.keys.begin().clone(),
            end: self.keys.end().clone(),
        }
    }

    pub fn reads_from_archive(&self) -> bool {
        matches!(&*self.sources, [only] if only.is_archive())
    }

    pub fn within(self, keys: KeyRange) -> Self {
        Self { keys, ..self }
    }

    pub fn inheriting(self, earlier: &Self, own: Claims) -> Self {
        let inherit = |own: Urgency, current: Urgency, earlier: Urgency| match own {
            Urgency::NONE => current.max(earlier),
            _ => current,
        };
        let claims = Claims {
            health: inherit(own.health, self.claims.health, earlier.claims.health),
            boundary: inherit(own.boundary, self.claims.boundary, earlier.claims.boundary),
        };
        Self {
            appetite: self.appetite.max(earlier.appetite),
            start: self.start.min(earlier.start),
            urgency: self.urgency.max(claims.strongest()),
            claims,
            ..self
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Agenda(BTreeMap<Rank, Relocation>);

impl Agenda {
    pub fn add(&mut self, relocation: Relocation) {
        self.0.entry(relocation.rank()).or_insert(relocation);
    }

    pub fn remove(&mut self, rank: &Rank) -> Option<Relocation> {
        self.0.remove(rank)
    }

    pub fn contains(&self, rank: &Rank) -> bool {
        self.0.contains_key(rank)
    }

    pub fn iter(&self) -> impl Iterator<Item = &Relocation> {
        self.0.values()
    }

    pub fn ranks(&self) -> impl Iterator<Item = &Rank> {
        self.0.keys()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl FromIterator<Relocation> for Agenda {
    fn from_iter<I: IntoIterator<Item = Relocation>>(relocations: I) -> Self {
        relocations
            .into_iter()
            .fold(Self::default(), |mut agenda, relocation| {
                agenda.add(relocation);
                agenda
            })
    }
}

impl IntoIterator for Agenda {
    type Item = Relocation;
    type IntoIter = std::collections::btree_map::IntoValues<Rank, Relocation>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_values()
    }
}
