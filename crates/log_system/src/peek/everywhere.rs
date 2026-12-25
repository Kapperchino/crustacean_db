use crustacean_core::{tag::Tag, version::Version};
use crustacean_runtime::event::Event;

use crate::{
    history::{Generation, History, is_transaction_state},
    peek::{
        choice::Choice,
        walk::{Dead, Spread, Walk},
    },
    program::{Pace, Program, Slot, Stretch},
};

pub struct Everywhere<'a> {
    pub history: &'a History<'a>,
    pub stretch: Stretch,
    pub pace: Pace,
}

impl Everywhere<'_> {
    pub fn open(&self, program: &mut Program) -> Slot {
        let Self {
            history,
            stretch,
            pace,
        } = *self;
        let sets = &history.sets;
        let choice = Choice::holding(stretch.tag, sets);
        let start = choice
            .as_ref()
            .map_or(stretch.end, |choice| choice.start.max(Version(0)));
        let walk = Walk::from(start, Spread::of(sets));
        match choice.filter(|_| start <= stretch.begin || start < stretch.end) {
            Some(choice) if start <= stretch.begin => {
                program.report(self.described(c"TLogPeekAllCurrentOnly", choice.names(sets)));
                program.open(choice.leg(0, sets, stretch, pace))
            }
            Some(choice) => {
                program.report(self.described(c"TLogPeekAllAddingCurrent", choice.names(sets)));
                let latest = Stretch {
                    begin: start,
                    ..stretch
                };
                let slot = program.open(choice.leg(0, sets, latest, pace));
                self.older(walk.started(slot), program)
            }
            None => self.older(walk, program),
        }
    }

    fn described(&self, kind: &'static std::ffi::CStr, best: String) -> Event {
        self.stretch.event(kind).detail(c"BestLogs", best)
    }

    fn older(&self, walk: Walk, program: &mut Program) -> Slot {
        let Stretch { tag, begin, .. } = self.stretch;
        self.back_to_beginning(walk, program)
            .unwrap_or_else(|Dead| program.open(self.history.nothing(tag, begin, Pace::Sequential)))
    }

    fn back_to_beginning(&self, walk: Walk, program: &mut Program) -> Result<Slot, Dead> {
        let Stretch { tag, begin, .. } = self.stretch;
        let mut generations = self.history.old.iter().enumerate();
        let walk = generations.try_fold(walk, |walk, (index, generation)| {
            match walk.has_reached(begin) {
                true => Ok(walk),
                false => self.through(walk, index, generation, program),
            }
        })?;
        let forgettable = is_transaction_state(tag) || tag == Tag::CACHE;
        match walk.has_reached(begin) || forgettable {
            true => Ok(program.open(walk.into_chain())),
            false => {
                let event = self.stretch.event(c"TLogPeekAllDead");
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
        let Self { stretch, pace, .. } = *self;
        let sets = &generation.sets;
        match Choice::holding(stretch.tag, sets) {
            None => {
                let event = stretch
                    .event(c"TLogPeekAllNoLocalSets")
                    .detail(c"LastBegin", walk.reached.0);
                program.report(event);
                match (walk.links.is_empty(), walk.spread) {
                    (true, Spread::Regional) => Ok(walk),
                    _ => Err(Dead),
                }
            }
            Some(choice) => {
                let start = choice.start;
                let spread = walk.spread.joined(Spread::of(sets));
                let walk = match walk.gap(stretch, start) {
                    Some(gap) => {
                        let event = self
                            .described(c"TLogPeekAllAddingOld", choice.names(sets))
                            .detail(c"LastBegin", walk.reached.0)
                            .detail(c"ThisBegin", gap.begin.0);
                        program.report(event);
                        let slot = program.open(choice.leg(index + 1, sets, gap, pace));
                        walk.extended(slot, gap)
                    }
                    None => walk,
                };
                Ok(walk.back_to(start, stretch.begin, spread))
            }
        }
    }
}
