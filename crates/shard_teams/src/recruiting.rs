use std::collections::{BTreeMap, BTreeSet};

use crate::tracker::Answer;

const MOST_IGNORED: usize = 2;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Address {
    pub family: u64,
    pub high: u64,
    pub low: u64,
    pub port: i64,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Occupation {
    Blocking,
    Ignored,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Resident {
    pub address: Address,
    pub occupation: Occupation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Crowd {
    pub address: Address,
    pub ignored: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Exclusions {
    pub addresses: BTreeSet<Address>,
    pub crowded: Vec<Crowd>,
}

impl Exclusions {
    pub fn new(residents: &[Resident], barred: &[Address]) -> Self {
        let at = |occupation| {
            let residents = residents.iter();
            residents
                .filter(move |resident| resident.occupation == occupation)
                .map(|resident| resident.address)
        };
        let mut ignored: BTreeMap<Address, usize> = BTreeMap::new();
        for address in at(Occupation::Ignored) {
            *ignored.entry(address).or_default() += 1;
        }
        let crowded: Vec<_> = ignored
            .into_iter()
            .filter(|(_, count)| *count > MOST_IGNORED)
            .map(|(address, ignored)| Crowd { address, ignored })
            .collect();
        Self {
            addresses: at(Occupation::Blocking)
                .chain(barred.iter().copied())
                .chain(crowded.iter().map(|crowd| crowd.address))
                .collect(),
            crowded,
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Twins {
    pub missing: i64,
    pub existing: usize,
    pub recruiting: Answer,
    pub none_healthy: Answer,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Held {
    Nothing,
    Elsewhere,
    Here,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Assignment {
    Alone,
    Hold,
    Pair,
}

#[repr(i32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Response {
    Cancel,
    Kill,
    Recheck,
    Rest,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Audit {
    pub response: Response,
    pub kills: usize,
}

impl Twins {
    fn surplus(&self) -> Answer {
        match self.missing {
            ..0 => Answer::Yes,
            _ => Answer::No,
        }
    }

    pub fn needs_audit(&self) -> Answer {
        let established = match self.existing {
            0 => Answer::No,
            _ => self.none_healthy,
        };
        self.surplus()
            .or(self.none_healthy)
            .and(self.recruiting.or(established))
    }

    pub fn needs_audit_when_unhealthy(&self) -> Answer {
        let established = match self.existing {
            0 => Answer::No,
            _ => Answer::Yes,
        };
        self.none_healthy.and(self.recruiting.or(established))
    }

    pub fn assign(&self, team_exists: Answer, held: Held) -> Assignment {
        match (team_exists, held, self.missing) {
            (Answer::Yes, Held::Nothing, 1..) => Assignment::Hold,
            (_, Held::Here, _) => Assignment::Pair,
            _ => Assignment::Alone,
        }
    }

    pub fn audit(&self) -> Audit {
        let least = match self.none_healthy {
            Answer::Yes => 1,
            Answer::No => 0,
        };
        let kills = self.missing.saturating_neg().max(least) as usize;
        let kills = kills.min(self.existing);
        let cancels = self.recruiting.and(self.surplus().or(self.none_healthy));
        let response = match (cancels, kills, self.recruiting) {
            (Answer::Yes, ..) => Response::Cancel,
            (Answer::No, 1.., _) => Response::Kill,
            (Answer::No, 0, Answer::Yes) => Response::Recheck,
            (Answer::No, 0, Answer::No) => Response::Rest,
        };
        Audit { response, kills }
    }
}
