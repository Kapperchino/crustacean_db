use crustacean_core::{tag::Tag, version::Version};
use crustacean_runtime::event::Event;

use crate::{
    history::{History, LogFormat, LogSet, Status, Uid},
    peek::choice::Choice,
    program::{Cursor, Leg, Pace, Program, Reading, Slot, Stretch},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Primary,
    Satellite,
}

pub struct ForWorker<'a> {
    pub history: &'a History<'a>,
    pub worker: Uid,
    pub tag: Tag,
    pub begin: Version,
    pub source: Source,
}

impl ForWorker<'_> {
    pub fn open(&self, program: &mut Program) -> Slot {
        let History {
            sets, old, status, ..
        } = self.history;
        let employs = |sets: &[LogSet]| sets.iter().any(|set| set.employs(self.worker));
        let former = old.iter().position(|generation| employs(&generation.sets));
        match (employs(sets), status, former) {
            (true, Status::Stopped, _) => self.read_stopped(program),
            (true, Status::Running, _) => self.read_running(program),
            (false, _, Some(index)) => self.read_old(index, program),
            (false, _, None) => {
                program.open(self.history.nothing(self.tag, self.begin, Pace::Sequential))
            }
        }
    }

    fn described(&self, kind: &'static std::ffi::CStr) -> Event {
        Event::info(kind)
            .detail(c"Tag", self.tag.to_string())
            .detail(c"Begin", self.begin.0)
    }

    fn until(&self, end: Version) -> Stretch {
        Stretch {
            tag: self.tag,
            begin: self.begin,
            end,
        }
    }

    fn wants(&self, set: &LogSet) -> bool {
        self.source == Source::Satellite && set.format >= LogFormat::WITH_PEEKABLE_SATELLITES
    }

    fn choice(
        &self,
        kind: &'static std::ffi::CStr,
        sets: &[LogSet],
        program: &mut Program,
    ) -> Choice {
        let choice = Choice::local(sets).expect("a generation has local logs");
        choice.sets.iter().for_each(|set| {
            let names = sets[*set].server_names();
            program.report(self.described(kind).detail(c"LogServers", names));
        });
        let satellite = choice
            .satellite(sets)
            .filter(|position| self.wants(&sets[*position]));
        Choice {
            best: satellite.unwrap_or(choice.best),
            ..choice
        }
    }

    fn read_stopped(&self, program: &mut Program) -> Slot {
        let sets = &self.history.sets;
        let choice = self.choice(c"TLogPeekLogRouterLocalSet", sets, program);
        program.report(self.described(c"TLogPeekLogRouterSets"));
        let stretch = self.until(self.history.end());
        program.open(choice.leg(0, sets, stretch, Pace::Parallel))
    }

    fn read_running(&self, program: &mut Program) -> Slot {
        let sets = &self.history.sets;
        let mut satellites = LogSet::local_positions(sets).filter(|set| sets[*set].is_satellite());
        let mut primaries = LogSet::local_positions(sets).filter(|set| !sets[*set].is_satellite());
        let best = satellites
            .next()
            .filter(|set| self.wants(&sets[*set]))
            .or_else(|| primaries.next())
            .expect("a running log system has local logs");
        let server = sets[best].preferred(self.tag);
        let event = self
            .described(c"TLogPeekLogRouterBestOnly")
            .detail(c"LogId", sets[best].servers[server].abbreviated());
        program.report(event);
        program.open(Cursor::Leg(Leg {
            generation: 0,
            sets: vec![best],
            best: 0,
            reading: Reading::Server(server),
            stretch: self.until(self.history.end()),
            pace: Pace::Parallel,
        }))
    }

    fn read_old(&self, index: usize, program: &mut Program) -> Slot {
        let History {
            old, recovered_at, ..
        } = self.history;
        let generation = &old[index];
        let sets = &generation.sets;
        let choice = self.choice(c"TLogPeekLogRouterOldLocalSet", sets, program);
        let recovered_at = recovered_at.map_or(-1, |version| version.0);
        let event = self
            .described(c"TLogPeekLogRouterOldSets")
            .detail(c"OldEpoch", generation.end.0)
            .detail(c"RecoveredAt", recovered_at)
            .detail(c"FirstOld", i64::from(index == 0));
        program.report(event);
        let recovered = self.history.recovered_end().filter(|_| index == 0);
        let stretch = self.until(recovered.unwrap_or(generation.end));
        program.open(choice.leg(index + 1, sets, stretch, Pace::Parallel))
    }
}
