use bytes::Bytes;
use crustacean_core::{error::ErrorCode, key::successor};
use crustacean_runtime::{coded, fault::Fault};

use crate::{
    chart::{Direction, END, Side},
    limits::{Amount, Limits, Quota},
    selector::Selector,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shard {
    pub begin: Bytes,
    pub end: Bytes,
}

coded!(Shard { begin, end });

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reply {
    pub amount: Amount,
    pub first: Bytes,
    pub last: Bytes,
    pub more: bool,
}

coded!(Reply {
    amount,
    first,
    last,
    more
});

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ask {
    pub begin: Selector,
    pub end: Selector,
    pub quota: Quota,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sought {
    pub key: Bytes,
    pub side: Side,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Course {
    Arrived,
    Locate(Sought),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rest {
    Nothing,
    More,
}

impl From<bool> for Rest {
    fn from(more: bool) -> Self {
        match more {
            true => Self::More,
            false => Self::Nothing,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    AtOnce,
    InParts,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ending {
    pub delivery: Delivery,
    pub rest: Rest,
    pub through: Option<Bytes>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stage {
    Continue,
    FallBack,
    Finish(Ending),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Recourse {
    Fail,
    FallBack(Sought),
    Retry(Sought),
}

#[derive(Clone, Debug)]
pub struct Trip {
    pub begin: Selector,
    pub end: Selector,
    pub limits: Limits,
    pub direction: Direction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reach {
    Whole,
    Clipped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Opening {
    Start,
    Inside,
}

pub struct Journey {
    trip: Trip,
    shard: Shard,
    reach: Reach,
    rows: i64,
}

pub struct Departure {
    pub journey: Journey,
    pub opening: Opening,
}

impl Journey {
    pub fn depart(trip: Trip) -> Result<Departure, Fault> {
        let limits = &trip.limits;
        let is_sound = !limits.is_reached()
            && (!limits.has_row_limit() || limits.rows >= limits.least_rows)
            && limits.least_rows >= 0;
        let opening = match trip.begin.key.is_empty() && trip.begin.offset < 1 {
            true => Opening::Start,
            false => Opening::Inside,
        };
        let begin = match opening {
            Opening::Start => Selector::first_at_or_after(Bytes::new()),
            Opening::Inside => trip.begin.clone(),
        };
        is_sound
            .then_some(Departure {
                journey: Self {
                    trip: Trip { begin, ..trip },
                    shard: Shard {
                        begin: Bytes::new(),
                        end: END,
                    },
                    reach: Reach::Whole,
                    rows: 0,
                },
                opening,
            })
            .ok_or_else(|| Fault::violated("the limits of a range read leave room for a row"))
    }

    fn sought(&self) -> Sought {
        let Trip {
            begin,
            end,
            direction,
            ..
        } = &self.trip;
        match direction {
            Direction::Forward => Sought {
                key: begin.key.clone(),
                side: begin.side(),
            },
            Direction::Backward => Sought {
                key: end.key.clone(),
                side: end.one_earlier().side(),
            },
        }
    }

    pub fn standing(&self) -> Shard {
        Shard {
            begin: self.trip.begin.key.clone(),
            end: self.trip.end.key.clone(),
        }
    }

    pub fn course(&self) -> Course {
        let end = &self.trip.end;
        match end.key.is_empty() && (end.offset < 1 || end.is_first_at_or_after()) {
            true => Course::Arrived,
            false => Course::Locate(self.sought()),
        }
    }

    pub fn ask(&mut self, shard: Shard, most: i32) -> Ask {
        let Trip {
            begin,
            end,
            limits,
            direction,
        } = &self.trip;
        let starts_at_shard = begin.is_first_at_or_after() && begin.key == shard.begin;
        let clips_begin = *direction == Direction::Backward
            && begin.one_earlier().is_surely_below(&shard.begin)
            && !starts_at_shard;
        let clips_end = *direction == Direction::Forward && end.is_surely_above(&shard.end);
        let ask = Ask {
            begin: match clips_begin {
                true => Selector::first_at_or_after(shard.begin.clone()),
                false => begin.clone(),
            },
            end: match clips_end {
                true => Selector::first_at_or_after(shard.end.clone()),
                false => end.clone(),
            },
            quota: limits.quota(*direction, most),
        };
        self.reach = match clips_begin || clips_end {
            true => Reach::Clipped,
            false => Reach::Whole,
        };
        self.shard = shard;
        ask
    }

    fn boundary(&self) -> Bytes {
        match self.trip.direction {
            Direction::Forward => self.shard.end.clone(),
            Direction::Backward => self.shard.begin.clone(),
        }
    }

    fn ends_at_begin(&self, reply: &Reply) -> bool {
        self.trip.direction == Direction::Backward
            && self.trip.begin.is_last_at_or_before()
            && reply.amount.rows > 0
            && reply.last == self.trip.begin.key
    }

    fn advance(&mut self, reply: &Reply) {
        let Trip {
            begin,
            end,
            direction,
            ..
        } = &mut self.trip;
        match (direction, reply.more) {
            (Direction::Forward, true) => *begin = Selector::first_after(reply.last.clone()),
            (Direction::Forward, false) => {
                *begin = Selector::first_at_or_after(self.shard.end.clone());
            }
            (Direction::Backward, true) => {
                *end = Selector::first_at_or_after(reply.last.clone());
            }
            (Direction::Backward, false) => {
                *end = Selector::first_at_or_after(self.shard.begin.clone());
            }
        }
    }

    pub fn digest(&mut self, reply: &Reply) -> Result<Stage, Fault> {
        let is_sound =
            (!reply.more || reply.amount.rows > 0) && self.trip.limits.admits(&reply.amount);
        let reach = match self.ends_at_begin(reply) {
            true => Reach::Whole,
            false => self.reach,
        };
        let limits = self.trip.limits.after(&reply.amount);
        let earlier = self.rows;
        self.trip.limits = limits;
        self.rows += i64::from(reply.amount.rows);
        let is_done = limits.is_reached()
            || (reach == Reach::Whole && !reply.more)
            || limits.has_satisfied_least_rows();
        let stage = match (is_done, reply.more, reply.amount.rows) {
            (true, ..) => Stage::Finish(Ending {
                delivery: match earlier {
                    0 => Delivery::AtOnce,
                    _ => Delivery::InParts,
                },
                rest: Rest::from(reach == Reach::Clipped || limits.is_reached() || reply.more),
                through: (reach == Reach::Clipped && !reply.more).then(|| self.boundary()),
            }),
            (false, false, 0) => Stage::FallBack,
            _ => {
                self.advance(reply);
                Stage::Continue
            }
        };
        is_sound
            .then_some(stage)
            .ok_or_else(|| Fault::violated("a range reply keeps to its request"))
    }

    pub fn recourse(&self, code: ErrorCode) -> Recourse {
        match code {
            ErrorCode::WRONG_SHARD_SERVER => Recourse::FallBack(self.sought()),
            ErrorCode::ALL_ALTERNATIVES_FAILED => Recourse::Retry(self.sought()),
            _ => Recourse::Fail,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outcome {
    pub amount: Amount,
    pub first: Bytes,
    pub last: Bytes,
    pub more: bool,
    pub from_start: bool,
    pub to_end: bool,
}

coded!(Outcome {
    amount,
    first,
    last,
    more,
    from_start,
    to_end
});

impl Trip {
    pub fn conflict(&self, outcome: &Outcome) -> Shard {
        let Self {
            begin,
            end,
            direction,
            ..
        } = self;
        let is_empty = outcome.amount.rows == 0;
        let (lowest, highest) = match direction {
            Direction::Forward => (&outcome.first, &outcome.last),
            Direction::Backward => (&outcome.last, &outcome.first),
        };
        let covers_begin = begin.offset > 0
            && (*direction == Direction::Forward || !outcome.more || begin.offset > 1);
        let covers_end = end.offset <= 1
            && (*direction == Direction::Backward || !outcome.more || end.offset <= 0);
        let is_ordered = begin.offset < end.offset;
        let from = match (outcome.from_start, covers_begin || is_empty) {
            (true, _) => Bytes::new(),
            (false, true) => begin.key.clone(),
            (false, false) => lowest.clone(),
        };
        let from = match is_ordered && end.key < from {
            true => end.key.clone(),
            false => from,
        };
        let to = match (outcome.to_end, covers_end || is_empty) {
            (true, _) => END,
            (false, true) => end.key.clone(),
            (false, false) => successor(highest),
        };
        let to = match is_ordered && begin.key > to {
            true => begin.key.clone(),
            false => to,
        };
        Shard {
            begin: from,
            end: to,
        }
    }
}
