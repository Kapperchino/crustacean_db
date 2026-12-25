use crate::tracker::Answer;

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Ban {
    None,
    Wiggling,
    Excluded,
    Failed,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Verdict {
    pub ban: Ban,
    pub address: usize,
}

impl Verdict {
    pub fn worst_of(bans: &[Ban]) -> Self {
        let start = Self {
            ban: Ban::None,
            address: 0,
        };
        bans.iter()
            .enumerate()
            .fold(start, |worst, (address, ban)| match *ban > worst.ban {
                true => Self { ban: *ban, address },
                false => worst,
            })
    }
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Calling {
    Storage,
    Twin,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rivalry {
    Harmless,
    Prevailing,
    Yielding,
}

impl Rivalry {
    pub fn between(healthy: Answer, its_shards: usize, own_shards: usize) -> Self {
        match (healthy, its_shards >= own_shards) {
            (Answer::No, _) => Self::Harmless,
            (Answer::Yes, true) => Self::Prevailing,
            (Answer::Yes, false) => Self::Yielding,
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Case {
    pub lagging: Answer,
    pub outranked: Answer,
    pub misplaced: Answer,
    pub misconfigured: Answer,
    pub ban: Ban,
    pub calling: Calling,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fate {
    Stays,
    Wiggles,
    Expelled,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fitness {
    pub undesired: Answer,
    pub misconfigured: Answer,
    pub fate: Fate,
}

impl Case {
    pub fn judge(&self) -> Fitness {
        let banned = match self.ban {
            Ban::None => Answer::No,
            Ban::Wiggling | Ban::Excluded | Ban::Failed => Answer::Yes,
        };
        let misconfigured = self.misconfigured.or(banned);
        Fitness {
            undesired: self
                .lagging
                .or(self.outranked)
                .or(self.misplaced)
                .or(misconfigured),
            misconfigured,
            fate: match (self.ban, self.calling) {
                (Ban::Wiggling, Calling::Storage) => Fate::Wiggles,
                (Ban::Failed, Calling::Storage) => Fate::Expelled,
                _ => Fate::Stays,
            },
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct Recovery {
    pub was_unhealthy: Answer,
    pub unhealthy: Answer,
    pub calling: Calling,
    pub teams: usize,
    pub desired_teams: usize,
    pub last_build_failed: Answer,
}

impl Recovery {
    pub fn needs_teams(&self) -> Answer {
        match (self.was_unhealthy, self.unhealthy, self.calling) {
            (Answer::Yes, Answer::No, Calling::Storage) => match self.teams < self.desired_teams {
                true => Answer::Yes,
                false => self.last_build_failed,
            },
            _ => Answer::No,
        }
    }
}
