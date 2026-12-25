use std::collections::VecDeque;

use crustacean_ratekeeper::allowance::Backlog;

use crate::request::{Ticket, Urgency};

#[derive(Debug)]
pub struct Shed<R> {
    pub lane: Urgency,
    pub ticket: Ticket<R>,
}

pub struct Queues<R> {
    batch: VecDeque<Ticket<R>>,
    normal: VecDeque<Ticket<R>>,
    immediate: VecDeque<Ticket<R>>,
}

impl<R> Default for Queues<R> {
    fn default() -> Self {
        Self {
            batch: VecDeque::new(),
            normal: VecDeque::new(),
            immediate: VecDeque::new(),
        }
    }
}

impl<R> Queues<R> {
    const LANES: [Urgency; 3] = [Urgency::Immediate, Urgency::Normal, Urgency::Batch];

    pub fn push(&mut self, lane: Urgency, ticket: Ticket<R>) {
        self.lane_mut(lane).push_back(ticket);
    }

    pub fn front(&self) -> Option<&Ticket<R>> {
        Self::LANES.iter().find_map(|lane| self.lane(*lane).front())
    }

    pub fn pop(&mut self) -> Option<Ticket<R>> {
        Self::LANES
            .iter()
            .find_map(|lane| self.lane_mut(*lane).pop_front())
    }

    pub fn shed_for(&mut self, urgency: Urgency) -> Option<Shed<R>> {
        Self::LANES
            .into_iter()
            .rev()
            .filter(|lane| *lane < urgency)
            .find_map(|lane| {
                self.lane_mut(lane)
                    .pop_front()
                    .map(|ticket| Shed { lane, ticket })
            })
    }

    pub fn waiting(&self, lane: Urgency) -> usize {
        self.lane(lane).len()
    }

    pub fn backlog(&self, least: Urgency) -> Backlog {
        let waits = Self::LANES
            .iter()
            .filter(|lane| **lane >= least)
            .any(|lane| self.waiting(*lane) > 0);
        match waits {
            true => Backlog::Waiting,
            false => Backlog::Empty,
        }
    }

    fn lane(&self, lane: Urgency) -> &VecDeque<Ticket<R>> {
        match lane {
            Urgency::Immediate => &self.immediate,
            Urgency::Normal => &self.normal,
            Urgency::Batch => &self.batch,
        }
    }

    fn lane_mut(&mut self, lane: Urgency) -> &mut VecDeque<Ticket<R>> {
        match lane {
            Urgency::Immediate => &mut self.immediate,
            Urgency::Normal => &mut self.normal,
            Urgency::Batch => &mut self.batch,
        }
    }
}
