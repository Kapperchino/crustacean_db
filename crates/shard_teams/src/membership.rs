use std::collections::BTreeMap;

use bytes::Bytes;

use crate::tracker::{Answer, Duty};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Rank {
    Bad,
    Large,
    Usual,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Newcomer {
    pub duty: Duty,
    pub fits_policy: Answer,
    pub large_teams: Answer,
    pub size: usize,
    pub usual_size: usize,
}

impl Newcomer {
    pub fn rank(self) -> Rank {
        let is_misfit = self.duty != Duty::Serving || self.fits_policy == Answer::No;
        let is_odd = self.large_teams == Answer::No && self.size != self.usual_size;
        match (is_misfit || is_odd, self.size > self.usual_size) {
            (true, _) => Rank::Bad,
            (false, true) => Rank::Large,
            (false, false) => Rank::Usual,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct TwinGoal {
    pub desired: i32,
    pub regions: i32,
    pub is_primary: Answer,
}

impl TwinGoal {
    pub fn here(self) -> i32 {
        match (self.regions > 1, self.is_primary) {
            (false, _) => self.desired,
            (true, Answer::No) => self.desired / self.regions,
            (true, Answer::Yes) => self.desired / self.regions + self.desired % self.regions,
        }
    }
}

#[derive(Default)]
pub struct LaggingZones(BTreeMap<Bytes, usize>);

impl LaggingZones {
    pub fn add(&mut self, zone: Bytes) {
        *self.0.entry(zone).or_default() += 1;
    }

    pub fn remove(&mut self, zone: &Bytes) {
        let count = self.0.get_mut(zone).expect("a lagging zone was counted");
        *count -= 1;
        if *count == 0 {
            self.0.remove(zone);
        }
    }

    pub fn outnumber_a_team(&self, team_size: usize) -> Answer {
        Answer::from(self.0.len() > team_size.saturating_sub(1).max(1))
    }
}
