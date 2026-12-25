use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::event::Event;

use crate::{
    history::{History, after},
    peek::{everywhere::Everywhere, remote::Remote},
    program::{Cursor, Gathering, Pace, Program, Slot, Stretch},
};

pub struct Tagged<'a> {
    pub history: &'a History<'a>,
    pub begin: Version,
    pub last: Option<Version>,
    pub pace: Pace,
}

impl Tagged<'_> {
    pub fn open_all(&self, tags: &[Tag], program: &mut Program) -> Slot {
        match tags {
            [] => {
                let event = Event::info(c"TLogPeekNoTags").detail(c"Begin", self.begin.0);
                program.report(event);
                self.nothing(Tag::INVALID, program)
            }
            [tag] => self.open(*tag, program),
            tags => {
                let parts = tags.iter().map(|tag| self.open(*tag, program)).collect();
                let gathering = match self.history.sets[0].locality {
                    Locality::UPGRADED => Gathering::TaggedAcrossUpgrade,
                    _ => Gathering::Tagged,
                };
                program.open(Cursor::Gather {
                    parts,
                    begin: self.begin,
                    end: self.last.map_or(self.history.end(), after),
                    gathering,
                })
            }
        }
    }

    pub fn open(&self, tag: Tag, program: &mut Program) -> Slot {
        let Self {
            history,
            begin,
            last,
            pace,
        } = *self;
        match (history.sets.is_empty(), tag.locality) {
            (true, _) => {
                let event = Event::info(c"TLogPeekNoLogSets")
                    .detail(c"Tag", tag.to_string())
                    .detail(c"Begin", begin.0);
                program.report(event);
                self.nothing(tag, program)
            }
            (false, Locality::REMOTE_LOG) => Remote {
                history,
                tag,
                begin,
                last,
                pace,
            }
            .open(program),
            (false, _) => {
                let end = history.end();
                let stretch = Stretch { tag, begin, end };
                Everywhere {
                    history,
                    stretch,
                    pace,
                }
                .open(program)
            }
        }
    }

    fn nothing(&self, tag: Tag, program: &mut Program) -> Slot {
        program.open(self.history.nothing(tag, self.begin, Pace::Sequential))
    }
}
