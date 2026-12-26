use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::successor};
use crustacean_runtime::fault::Fault;

use crate::{
    chart::Direction,
    journey::{Ask, Reply, Rest, Shard},
    limits::Limits,
    selector::Selector,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Leg {
    Ask,
    Locate,
    Finish(Rest),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Repair {
    Fail,
    Refresh,
}

#[derive(Clone, Copy)]
enum Coverage {
    Partial,
    Whole,
}

pub struct Survey {
    keys: Shard,
    limits: Limits,
    direction: Direction,
    shards: Vec<Shard>,
    current: usize,
    rows: i64,
}

impl Survey {
    pub fn new(keys: Shard, limits: Limits, direction: Direction) -> Self {
        Self {
            keys,
            limits,
            direction,
            shards: Vec::new(),
            current: 0,
            rows: 0,
        }
    }

    pub fn keys(&self) -> &Shard {
        &self.keys
    }

    pub fn current(&self) -> usize {
        self.current
    }

    pub fn enter(&mut self, shards: Vec<Shard>) {
        self.shards = shards;
        self.current = 0;
    }

    pub fn shard(&self) -> &Shard {
        &self.shards[self.current]
    }

    pub fn ask(&self, most: i32) -> Ask {
        let Shard { begin, end } = self.shard().clone();
        Ask {
            begin: Selector::first_at_or_after(begin),
            end: Selector::first_at_or_after(end),
            quota: self.limits.quota(self.direction, most),
        }
    }

    pub fn digest(&mut self, reply: &Reply) -> Result<Leg, Fault> {
        let is_sound = self.limits.admits(&reply.amount);
        self.limits = self.limits.after(&reply.amount);
        self.rows += i64::from(reply.amount.rows);
        let ends_shard = self.direction == Direction::Backward
            && reply.amount.rows > 0
            && reply.last == self.shard().begin;
        let more = reply.more && !ends_shard;
        let leg = match (self.limits.is_reached(), more, reply.amount.rows) {
            _ if !is_sound => Err(Fault::violated("a range reply keeps to its row limit")),
            (true, ..) => Ok(Leg::Finish(Rest::More)),
            (false, true, 0) => Err(Fault::violated("a reply that has more has a row")),
            (false, true, _) => {
                self.narrow(&reply.last);
                Ok(self.after_shard(self.coverage()))
            }
            (false, false, _) => Ok(self.after_shard(Coverage::Whole)),
        }?;
        Ok(match leg {
            Leg::Ask if self.limits.has_satisfied_least_rows() && self.rows > 0 => {
                Leg::Finish(Rest::More)
            }
            leg => leg,
        })
    }

    fn narrow(&mut self, last: &Bytes) {
        let shard = &mut self.shards[self.current];
        match self.direction {
            Direction::Forward => shard.begin = successor(last),
            Direction::Backward => shard.end = last.clone(),
        }
    }

    fn coverage(&self) -> Coverage {
        match self.shard().begin == self.shard().end {
            true => Coverage::Whole,
            false => Coverage::Partial,
        }
    }

    fn after_shard(&mut self, coverage: Coverage) -> Leg {
        match (coverage, self.current + 1 == self.shards.len()) {
            (Coverage::Partial, _) => Leg::Ask,
            (Coverage::Whole, false) => {
                self.current += 1;
                Leg::Ask
            }
            (Coverage::Whole, true) => {
                let left = self.beyond();
                match left.begin >= left.end {
                    true => Leg::Finish(Rest::Nothing),
                    false => {
                        self.keys = left;
                        Leg::Locate
                    }
                }
            }
        }
    }

    fn beyond(&self) -> Shard {
        let Shard { begin, end } = self.shard().clone();
        match self.direction {
            Direction::Forward => Shard {
                begin: end,
                end: self.keys.end.clone(),
            },
            Direction::Backward => Shard {
                begin: self.keys.begin.clone(),
                end: begin,
            },
        }
    }

    pub fn repair(&mut self, code: ErrorCode) -> Repair {
        match code {
            ErrorCode::WRONG_SHARD_SERVER | ErrorCode::ALL_ALTERNATIVES_FAILED => {
                let Shard { begin, end } = self.shard().clone();
                match self.direction {
                    Direction::Forward => self.keys.begin = begin,
                    Direction::Backward => self.keys.end = end,
                }
                Repair::Refresh
            }
            _ => Repair::Fail,
        }
    }
}
