use bytes::Bytes;
use crustacean_runtime::fault::Fault;

use crate::{codec::Coded, identity::Identity};

const RANK_SHIFT: u32 = 57;
const EXCLUSION_SHIFT: u32 = 60;
const REGION_SHIFT: u32 = 61;
const PERSON_BITS: u64 = !(0b111_1111 << RANK_SHIFT);
const REMOTE_REGION: u64 = 1;
const UNKNOWN_REGION: u64 = 3;
const UNWANTED_REGION: u64 = 4;
const WORST_REGION: u64 = 5;
const UNSET_FITNESS: u64 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Rank(u64);

impl Rank {
    pub fn new(fitness: u8, excluded: u8, region: u8) -> Self {
        let bits = (u64::from(fitness) << RANK_SHIFT)
            | (u64::from(excluded) << EXCLUSION_SHIFT)
            | (u64::from(region) << REGION_SHIFT);
        Self(bits >> RANK_SHIFT)
    }

    pub fn is_misplaced(self) -> bool {
        self.is_excluded()
            || matches!(
                self.region(),
                REMOTE_REGION | UNWANTED_REGION | WORST_REGION
            )
    }

    pub fn is_unfit(self) -> bool {
        self.fitness() > UNSET_FITNESS
    }

    fn fitness(self) -> u64 {
        self.0 & 0b111
    }

    fn is_excluded(self) -> bool {
        self.0 >> (EXCLUSION_SHIFT - RANK_SHIFT) & 1 == 1
    }

    fn region(self) -> u64 {
        self.0 >> (REGION_SHIFT - RANK_SHIFT)
    }

    fn is_remote_after(self, before: Self) -> bool {
        before.region() == UNKNOWN_REGION && self.region() == REMOTE_REGION
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route {
    Here,
    Elsewhere,
}

#[derive(Clone, Debug)]
pub struct Leader {
    pub change: Identity,
    pub information: Bytes,
    pub route: Route,
}

impl Leader {
    pub fn elsewhere(connection: Bytes) -> Self {
        Self {
            change: Identity::NONE,
            information: connection,
            route: Route::Elsewhere,
        }
    }

    pub fn person(&self) -> Identity {
        Identity {
            first: self.change.first & PERSON_BITS,
            second: self.change.second,
        }
    }

    pub fn rank(&self) -> Rank {
        Rank(self.change.first >> RANK_SHIFT)
    }

    pub fn ranked(self, rank: Rank) -> Self {
        let person = self.person();
        Self {
            change: Identity {
                first: person.first | (rank.0 << RANK_SHIFT),
                second: person.second,
            },
            ..self
        }
    }

    pub fn is_same_person(&self, other: &Self) -> bool {
        self.person() == other.person()
    }

    pub fn yields_to(&self, candidate: &Self) -> bool {
        match self.is_same_person(candidate) {
            true => self.rank() < candidate.rank(),
            false => self.rank() > candidate.rank(),
        }
    }

    pub fn is_news_after(&self, before: &Self) -> bool {
        !self.is_same_person(before)
            || self.change > before.change
            || self.rank().is_remote_after(before.rank())
    }
}

impl Coded for Leader {
    fn write(&self, output: &mut Vec<u8>) {
        self.change.write(output);
        self.information.write(output);
        (self.route == Route::Elsewhere).write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            change: Identity::read(input)?,
            information: Bytes::read(input)?,
            route: match bool::read(input)? {
                true => Route::Elsewhere,
                false => Route::Here,
            },
        })
    }
}

pub fn change_of(leader: Option<&Leader>) -> Identity {
    leader.map_or(Identity::NONE, |leader| leader.change)
}
