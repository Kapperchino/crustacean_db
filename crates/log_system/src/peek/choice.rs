use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};

use crate::{
    history::LogSet,
    program::{Cursor, Leg, Pace, Reading, Stretch},
};

pub struct Choice {
    pub sets: Vec<usize>,
    pub best: usize,
    pub start: Version,
}

impl Choice {
    pub fn holding(tag: Tag, sets: &[LogSet]) -> Option<Self> {
        let holding = |set: &LogSet| {
            let everywhere = matches!(
                tag.locality,
                Locality::TRANSACTION_STATE | Locality::LOG_ROUTER
            ) || tag == Tag::TRANSACTION_STATE;
            let primary = tag.locality == Locality::UPGRADED || tag == Tag::CACHE;
            set.holds_every_region()
                || set.locality == tag.locality
                || everywhere
                || (primary && !set.is_satellite())
        };
        Self::among(sets, holding)
    }

    pub fn local(sets: &[LogSet]) -> Option<Self> {
        Self::among(sets, |_| true)
    }

    fn among(sets: &[LogSet], wanted: impl Fn(&LogSet) -> bool) -> Option<Self> {
        let chosen: Vec<usize> = LogSet::local_positions(sets)
            .filter(|set| wanted(&sets[*set]))
            .collect();
        let start = chosen.iter().map(|set| sets[*set].start).max()?;
        let best = chosen.iter().rposition(|set| !sets[*set].is_satellite());
        Some(Self {
            best: best.unwrap_or(0),
            sets: chosen,
            start,
        })
    }

    pub fn satellite(&self, sets: &[LogSet]) -> Option<usize> {
        self.sets.iter().rposition(|set| sets[*set].is_satellite())
    }

    pub fn names(&self, sets: &[LogSet]) -> String {
        sets[self.sets[self.best]].server_names()
    }

    pub fn leg(self, generation: usize, sets: &[LogSet], stretch: Stretch, pace: Pace) -> Cursor {
        Cursor::Leg(Leg {
            generation,
            reading: Reading::Sets(sets[self.sets[self.best]].preferred(stretch.tag)),
            sets: self.sets,
            best: self.best,
            stretch,
            pace,
        })
    }
}
