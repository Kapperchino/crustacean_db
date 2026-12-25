use crustacean_core::{tag::Tag, version::Version};

use crate::{
    history::{Generation, History, LogSet, after},
    peek::walk::{Dead, Spread, Walk},
    program::{Cursor, Leg, Pace, Program, Reading, Slot, Stretch},
};

pub struct Remote<'a> {
    pub history: &'a History<'a>,
    pub tag: Tag,
    pub begin: Version,
    pub last: Option<Version>,
    pub pace: Pace,
}

impl Remote<'_> {
    pub fn open(&self, program: &mut Program) -> Slot {
        let sets = &self.history.sets;
        let recovered = self.history.recovered_end().unwrap_or(Version(0));
        let start = local_start(sets).map_or(recovered, |start| start.max(recovered));
        match (routed_set(sets), start <= self.begin) {
            (None, _) => {
                program.report(self.shown().event(c"TLogPeekRemoteNoBestSet"));
                self.nothing(program)
            }
            (Some(best), true) => {
                self.report_best(c"TLogPeekRemoteBestOnly", best, start, program);
                self.latest(best, self.begin, program)
            }
            (Some(best), false) => {
                self.report_best(c"TLogPeekRemoteAddingBest", best, start, program);
                let latest = self.latest(best, start, program);
                let walk = Walk::from(start, Spread::Regional).started(latest);
                self.back_to_beginning(walk, program)
                    .unwrap_or_else(|Dead| self.nothing(program))
            }
        }
    }

    fn shown(&self) -> Stretch {
        Stretch {
            tag: self.tag,
            begin: self.begin,
            end: self.last.unwrap_or(self.history.end()),
        }
    }

    fn nothing(&self, program: &mut Program) -> Slot {
        program.open(self.history.nothing(self.tag, self.begin, self.pace))
    }

    fn report_best(
        &self,
        kind: &'static std::ffi::CStr,
        best: usize,
        start: Version,
        program: &mut Program,
    ) {
        let event = self
            .shown()
            .event(kind)
            .detail(c"BestSet", best)
            .detail(c"BestSetStart", start.0)
            .detail(c"LogRouterIds", self.history.sets[best].router_names());
        program.report(event);
    }

    fn latest(&self, best: usize, begin: Version, program: &mut Program) -> Slot {
        let stretch = Stretch {
            tag: self.tag,
            begin,
            end: self.last.map_or(self.history.end(), after),
        };
        self.routed(0, best, stretch, program)
    }

    fn routed(
        &self,
        generation: usize,
        best: usize,
        stretch: Stretch,
        program: &mut Program,
    ) -> Slot {
        program.open(Cursor::Leg(Leg {
            generation,
            sets: vec![best],
            best: 0,
            reading: Reading::Routers,
            stretch,
            pace: self.pace,
        }))
    }

    fn back_to_beginning(&self, walk: Walk, program: &mut Program) -> Result<Slot, Dead> {
        let mut generations = self.history.old.iter().enumerate();
        let walk = generations.try_fold(walk, |walk, (index, generation)| {
            match walk.has_reached(self.begin) {
                true => Ok(walk),
                false => self.through(walk, index, generation, program),
            }
        })?;
        match walk.has_reached(self.begin) {
            true => Ok(program.open(walk.into_chain())),
            false => {
                let event = self.shown().event(c"TLogPeekRemoteDead");
                program.report(walk.described(event, self.history));
                Err(Dead)
            }
        }
    }

    fn through(
        &self,
        walk: Walk,
        index: usize,
        generation: &Generation,
        program: &mut Program,
    ) -> Result<Walk, Dead> {
        let sets = &generation.sets;
        let start = local_start(sets).unwrap_or(self.begin);
        let unbounded = Stretch {
            end: walk.reached,
            ..self.shown()
        };
        match (routed_set(sets), walk.gap(unbounded, start)) {
            (None, _) => {
                program.report(self.shown().event(c"TLogPeekRemoteNoOldBestSet"));
                Err(Dead)
            }
            (Some(_), None) => Ok(walk),
            (Some(best), Some(gap)) => {
                let event = self
                    .shown()
                    .event(c"TLogPeekRemoteAddingOldBest")
                    .detail(c"BestOldSet", best)
                    .detail(c"LogRouterIds", sets[best].router_names())
                    .detail(c"LastBegin", walk.reached.0)
                    .detail(c"ThisBegin", gap.begin.0)
                    .detail(c"BestStartVer", sets[best].start.0);
                program.report(event);
                let slot = self.routed(index + 1, best, gap, program);
                let walk = walk.extended(slot, gap);
                Ok(walk.back_to(start, self.begin, Spread::Regional))
            }
        }
    }
}

fn local_start(sets: &[LogSet]) -> Option<Version> {
    let local = sets.iter().filter(|set| set.is_local());
    local.map(|set| set.start).max()
}

fn routed_set(sets: &[LogSet]) -> Option<usize> {
    let mut routed = (0..sets.len()).filter(|set| !sets[*set].routers.is_empty());
    let best = routed.next();
    assert!(
        routed.next().is_none(),
        "at most one set of a generation has log routers"
    );
    best
}
