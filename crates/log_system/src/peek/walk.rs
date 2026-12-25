use crustacean_core::version::Version;
use crustacean_runtime::event::Event;

use crate::{
    history::{History, LogSet},
    program::{Cursor, Slot, Stretch},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Spread {
    Regional,
    Unpartitioned,
}

impl Spread {
    pub fn of(sets: &[LogSet]) -> Self {
        match sets.iter().any(LogSet::holds_every_region) {
            true => Self::Unpartitioned,
            false => Self::Regional,
        }
    }

    pub fn joined(self, other: Self) -> Self {
        match (self, other) {
            (Self::Regional, Self::Regional) => Self::Regional,
            _ => Self::Unpartitioned,
        }
    }
}

pub struct Dead;

pub struct Walk {
    pub links: Vec<Slot>,
    pub ends: Vec<Version>,
    pub reached: Version,
    pub spread: Spread,
}

impl Walk {
    pub fn from(reached: Version, spread: Spread) -> Self {
        Self {
            links: Vec::new(),
            ends: Vec::new(),
            reached,
            spread,
        }
    }

    pub fn has_reached(&self, begin: Version) -> bool {
        self.reached <= begin
    }

    pub fn gap(&self, stretch: Stretch, start: Version) -> Option<Stretch> {
        let gap = Stretch {
            begin: start.max(stretch.begin),
            end: self.reached.min(stretch.end),
            ..stretch
        };
        (gap.begin < gap.end).then_some(gap)
    }

    pub fn started(mut self, slot: Slot) -> Self {
        self.links.push(slot);
        self
    }

    pub fn extended(mut self, slot: Slot, gap: Stretch) -> Self {
        self.ends.push(gap.end);
        self.started(slot)
    }

    pub fn back_to(self, start: Version, begin: Version, spread: Spread) -> Self {
        Self {
            reached: self.reached.min(start.max(begin)),
            spread,
            ..self
        }
    }

    pub fn described(&self, event: Event, history: &History) -> Event {
        event
            .detail(c"LastBegin", self.reached.0)
            .detail(c"OldLogDataSize", history.old.len())
    }

    pub fn into_chain(self) -> Cursor {
        Cursor::Chain {
            links: self.links,
            ends: self.ends,
        }
    }
}
