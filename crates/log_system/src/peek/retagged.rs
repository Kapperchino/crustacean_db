use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::event::Event;

use crate::{
    history::History,
    peek::regional::{Fidelity, Regional, Removed},
    program::{Cursor, Program, Slot, Stretch},
};

#[derive(Clone, Copy, Debug)]
pub struct FormerTag {
    pub until: Version,
    pub tag: Tag,
}

pub struct Retagged<'a> {
    pub history: &'a History<'a>,
    pub tag: Tag,
    pub begin: Version,
    pub former: &'a [FormerTag],
}

impl Retagged<'_> {
    pub fn open(&self, program: &mut Program) -> Result<Slot, Removed> {
        let relevant = self
            .former
            .iter()
            .rposition(|former| former.until > self.begin);
        let former = &self.former[..relevant.map_or(0, |last| last + 1)];
        match former.first() {
            None => {
                program.report(self.described(c"TLogPeekSingleNoHistory", self.begin));
                self.named(self.tag, self.begin, self.history.end(), program)
            }
            Some(FormerTag { until, .. }) => {
                program.report(self.described(c"TLogPeekSingleAddingLocal", *until));
                let newest = self.named(self.tag, *until, self.history.end(), program)?;
                let begins = former[1..]
                    .iter()
                    .map(|older| older.until.max(self.begin))
                    .chain([self.begin]);
                let older = former
                    .iter()
                    .zip(begins)
                    .map(|(former, begin)| {
                        let event = self
                            .described(c"TLogPeekSingleAddingOld", begin)
                            .detail(c"HistoryTag", former.tag.to_string())
                            .detail(c"End", former.until.0);
                        program.report(event);
                        self.named(former.tag, begin, former.until, program)
                    })
                    .collect::<Result<Vec<Slot>, Removed>>()?;
                Ok(program.open(Cursor::Chain {
                    links: [newest].into_iter().chain(older).collect(),
                    ends: former.iter().map(|former| former.until).collect(),
                }))
            }
        }
    }

    fn described(&self, kind: &'static std::ffi::CStr, begin: Version) -> Event {
        Event::info(kind)
            .detail(c"Tag", self.tag.to_string())
            .detail(c"Begin", begin.0)
    }

    fn named(
        &self,
        tag: Tag,
        begin: Version,
        end: Version,
        program: &mut Program,
    ) -> Result<Slot, Removed> {
        let stretch = Stretch { tag, begin, end };
        Regional::new(
            self.history,
            stretch,
            Locality::INVALID,
            Fidelity::OneServer,
        )
        .open(program)
    }
}
