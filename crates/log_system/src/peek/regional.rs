use crustacean_core::tag::Locality;
use crustacean_runtime::event::Event;

use crate::{
    history::{Generation, History, LogSet, is_transaction_state},
    peek::walk::{Spread, Walk},
    program::{Cursor, Leg, Pace, Program, Reading, Slot, Stretch},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Removed;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fidelity {
    OneServer,
    Quorum,
}

impl Fidelity {
    fn pace(self) -> Pace {
        match self {
            Self::OneServer => Pace::Sequential,
            Self::Quorum => Pace::Parallel,
        }
    }
}

pub struct Regional<'a> {
    history: &'a History<'a>,
    stretch: Stretch,
    region: Locality,
    fidelity: Fidelity,
}

impl<'a> Regional<'a> {
    pub fn new(
        history: &'a History<'a>,
        stretch: Stretch,
        fallback: Locality,
        fidelity: Fidelity,
    ) -> Self {
        let region = match stretch.tag.locality {
            own @ (Locality(0..) | Locality::UPGRADED | Locality::SPECIAL) => own,
            _ => fallback,
        };
        assert!(
            region.0 >= 0 || is_any_region(region),
            "a regional peek names the region it reads"
        );
        Self {
            history,
            stretch,
            region,
            fidelity,
        }
    }

    pub fn open(&self, program: &mut Program) -> Result<Slot, Removed> {
        let Self {
            history, stretch, ..
        } = *self;
        let sets = &history.sets;
        let best = self.set_among(sets);
        match best.map(|best| (best, sets[best].start)) {
            None => self.nowhere(program),
            Some((best, start)) if start <= stretch.begin => {
                Ok(self.current(c"TLogPeekLocalBestOnly", best, stretch, program))
            }
            Some((best, start)) => {
                let walk = Walk::from(start, Spread::of(&sets[best..=best]));
                let walk = match start < stretch.end {
                    true => {
                        let latest = Stretch {
                            begin: start,
                            ..stretch
                        };
                        let kind = c"TLogPeekLocalAddingBest";
                        walk.started(self.current(kind, best, latest, program))
                    }
                    false => walk,
                };
                self.back_to_beginning(walk, program)
            }
        }
    }

    fn set_among(&self, sets: &[LogSet]) -> Option<usize> {
        sets.iter().position(|set| {
            let holds = set.holds_every_region() || set.locality == self.region;
            set.has_servers() && (holds || is_any_region(self.region))
        })
    }

    fn nowhere(&self, program: &mut Program) -> Result<Slot, Removed> {
        let Stretch { tag, begin, .. } = self.stretch;
        let regions = regions(&self.history.sets);
        let event = self
            .stretch
            .event(c"TLogPeekLocalNoBestSet")
            .detail(c"LogCount", regions);
        program.report(event);
        match (self.fidelity, regions) {
            (Fidelity::OneServer, 0 | 1) => {
                Ok(program.open(self.history.nothing(tag, begin, Pace::Sequential)))
            }
            _ => Err(Removed),
        }
    }

    fn current(
        &self,
        kind: &'static std::ffi::CStr,
        best: usize,
        stretch: Stretch,
        program: &mut Program,
    ) -> Slot {
        let set = &self.history.sets[best];
        let server = set.preferred(stretch.tag);
        let event = self
            .stretch
            .event(kind)
            .detail(c"BestSet", best)
            .detail(c"BestSetStart", set.start.0)
            .detail(c"LogId", set.servers[server].abbreviated());
        program.report(event);
        let reading = match self.fidelity {
            Fidelity::OneServer => Reading::Server(server),
            Fidelity::Quorum => Reading::Quorum(server),
        };
        program.open(Cursor::Leg(Leg {
            generation: 0,
            sets: vec![best],
            best: 0,
            reading,
            stretch,
            pace: self.fidelity.pace(),
        }))
    }

    fn back_to_beginning(&self, walk: Walk, program: &mut Program) -> Result<Slot, Removed> {
        let Stretch { tag, begin, .. } = self.stretch;
        let mut generations = self.history.old.iter().enumerate();
        let walk = generations.try_fold(walk, |walk, (index, generation)| {
            match walk.has_reached(begin) {
                true => Ok(walk),
                false => self.through(walk, index, generation, program),
            }
        })?;
        let forgettable = is_transaction_state(tag) && !walk.links.is_empty();
        match walk.has_reached(begin) || forgettable {
            true => Ok(program.open(walk.into_chain())),
            false => {
                program.report(self.described(c"TLogPeekLocalDead", &walk));
                Err(Removed)
            }
        }
    }

    fn described(&self, kind: &'static std::ffi::CStr, walk: &Walk) -> Event {
        walk.described(self.stretch.event(kind), self.history)
    }

    fn through(
        &self,
        walk: Walk,
        index: usize,
        generation: &Generation,
        program: &mut Program,
    ) -> Result<Walk, Removed> {
        let sets = &generation.sets;
        let best = self.set_among(sets);
        let local = best.is_some_and(|best| sets[best].is_local());
        match (best, local, walk.spread) {
            (None, ..) => self.over(walk, index, generation, program),
            (Some(_), false, Spread::Unpartitioned) => {
                let event = self
                    .described(c"TLogPeekLocalRemoteBeforeSpecial", &walk)
                    .detail(c"Idx", index);
                program.report(event);
                Err(Removed)
            }
            (Some(best), ..) => {
                let set = &sets[best];
                let walk = match walk.gap(self.stretch, set.start) {
                    Some(gap) => {
                        let event = self
                            .stretch
                            .event(c"TLogPeekLocalAddingOldBest")
                            .detail(c"BestOldSet", best)
                            .detail(c"LogServers", set.server_names())
                            .detail(c"ThisBegin", gap.begin.0)
                            .detail(c"LastBegin", walk.reached.0);
                        program.report(event);
                        let slot = program.open(Cursor::Leg(Leg {
                            generation: index + 1,
                            sets: vec![best],
                            best: 0,
                            reading: Reading::Quorum(set.preferred(gap.tag)),
                            stretch: gap,
                            pace: self.fidelity.pace(),
                        }));
                        walk.extended(slot, gap)
                    }
                    None => walk,
                };
                let spread = Spread::of(&sets[best..=best]);
                Ok(walk.back_to(set.start, self.stretch.begin, spread))
            }
        }
    }

    fn over(
        &self,
        walk: Walk,
        index: usize,
        generation: &Generation,
        program: &mut Program,
    ) -> Result<Walk, Removed> {
        let regions = regions(&generation.sets);
        let unpartitioned = walk.spread == Spread::Unpartitioned;
        let event = self
            .described(c"TLogPeekLocalNoBestSet", &walk)
            .detail(c"Idx", index)
            .detail(c"LogRouterTags", generation.router_tags)
            .detail(c"LogCount", regions)
            .detail(c"FoundSpecial", i64::from(unpartitioned));
        program.report(event);
        match generation.router_tags == 0 || regions > 1 || unpartitioned {
            true => Err(Removed),
            false => Ok(walk),
        }
    }
}

fn is_any_region(locality: Locality) -> bool {
    matches!(locality, Locality::UPGRADED | Locality::SPECIAL)
}

fn regions(sets: &[LogSet]) -> usize {
    sets.iter()
        .filter(|set| set.has_servers() && !set.is_satellite())
        .count()
}
