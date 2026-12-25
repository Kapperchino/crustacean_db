use std::collections::VecDeque;

use crustacean_runtime::{
    event::{Event, Severity},
    host::Host,
};

use crate::{ask::Reply, leader::Leader};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entrance {
    Waiting,
    Dispersed,
}

pub struct Crowd {
    waiting: VecDeque<Reply<Option<Leader>>>,
    limit: usize,
}

impl Crowd {
    pub fn new(limit: usize) -> Self {
        Self {
            waiting: VecDeque::new(),
            limit,
        }
    }

    pub fn len(&self) -> usize {
        self.waiting.len()
    }

    pub fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    pub fn join(
        &mut self,
        reply: Reply<Option<Leader>>,
        nominee: Option<&Leader>,
        host: &impl Host,
    ) -> Entrance {
        self.waiting.push_back(reply);
        match self.len() > self.limit {
            false => Entrance::Waiting,
            true => {
                host.report(
                    Event::new(Severity::Alarm, c"TooManyNotifications")
                        .detail(c"Amount", self.len()),
                );
                self.tell_all(nominee);
                Entrance::Dispersed
            }
        }
    }

    pub fn tell_all(&mut self, leader: Option<&Leader>) {
        self.waiting
            .drain(..)
            .for_each(|reply| reply.answer(leader.cloned()));
    }

    pub fn tell_first(&mut self, leader: &Leader) {
        self.waiting
            .pop_front()
            .into_iter()
            .for_each(|reply| reply.answer(Some(leader.clone())));
    }
}
