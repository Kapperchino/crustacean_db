use std::cmp::Ordering;

use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;

use crate::evaluation::Stamp;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Claim {
    Granted,
    Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Lock {
    Held,
    Lost,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Activity {
    Idle,
    Serving,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Holding {
    pub stamp: Stamp,
    pub activity: Activity,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Request {
    Assign,
    Reassign,
    Revoke,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Repeated(usize),
    Outranked(Vec<usize>),
    Applied,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Change {
    pub cancelled: Vec<usize>,
    pub outcome: Outcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    Cancelled,
    Replaced,
    Retained,
    Repeated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Extent {
    Same,
    Different,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Resumption {
    Refused,
    Repeated,
    Renewed,
}

impl Claim {
    pub fn new(proposed: Stamp, previous: Stamp) -> Self {
        match proposed >= previous {
            true => Self::Granted,
            false => Self::Refused,
        }
    }
}

impl Lock {
    pub fn new(ours: Stamp, owner: Stamp) -> Result<Self, ErrorCode> {
        match ours.cmp(&owner) {
            Ordering::Equal => Ok(Self::Held),
            Ordering::Less => Ok(Self::Lost),
            Ordering::Greater => {
                Err(Fault::violated("the lock is never older than its holder").code)
            }
        }
    }
}

impl Holding {
    fn superseded(&self) -> Fate {
        match self.activity {
            Activity::Serving => Fate::Cancelled,
            Activity::Idle => Fate::Replaced,
        }
    }

    fn fate(&self, request: Request, stamp: Stamp) -> Fate {
        match (stamp.cmp(&self.stamp), request) {
            (Ordering::Greater, _) | (Ordering::Equal, Request::Reassign) => self.superseded(),
            (Ordering::Equal, Request::Assign | Request::Revoke) => Fate::Repeated,
            (Ordering::Less, _) => Fate::Retained,
        }
    }

    pub fn resume(&self, extent: Extent, stamp: Stamp) -> Resumption {
        match (extent, self.activity, stamp.cmp(&self.stamp)) {
            (Extent::Same, Activity::Serving, Ordering::Greater) => Resumption::Renewed,
            (Extent::Same, Activity::Serving, Ordering::Equal) => Resumption::Repeated,
            _ => Resumption::Refused,
        }
    }
}

impl Change {
    pub fn new(holdings: &[Holding], request: Request, stamp: Stamp) -> Self {
        let fates: Vec<Fate> = holdings
            .iter()
            .map(|holding| holding.fate(request, stamp))
            .collect();
        let repeated = fates.iter().position(|fate| *fate == Fate::Repeated);
        let met = |wanted: Fate| -> Vec<usize> {
            fates
                .iter()
                .take(repeated.unwrap_or(fates.len()))
                .enumerate()
                .filter_map(|(index, fate)| (*fate == wanted).then_some(index))
                .collect()
        };
        let retained = met(Fate::Retained);
        let outcome = match (repeated, retained.is_empty()) {
            (Some(index), _) => Outcome::Repeated(index),
            (None, false) => Outcome::Outranked(retained),
            (None, true) => Outcome::Applied,
        };
        Self {
            cancelled: met(Fate::Cancelled),
            outcome,
        }
    }
}
