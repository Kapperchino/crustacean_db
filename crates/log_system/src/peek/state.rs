use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::event::Event;

use crate::{
    history::{History, LogFormat, after},
    peek::{
        everywhere::Everywhere,
        regional::{Fidelity, Regional, Removed},
    },
    program::{Cursor, Gathering, Pace, Program, Slot, Stretch},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Popped {
    Kept,
    Discardable,
}

impl Popped {
    fn gathering(self) -> Gathering {
        match self {
            Self::Kept => Gathering::TransactionState,
            Self::Discardable => Gathering::DiscardableTransactionState,
        }
    }
}

enum Origin {
    Everywhere,
    Region,
    RegionUntil(Version),
}

pub struct TransactionState<'a> {
    pub history: &'a History<'a>,
    pub begin: Version,
    pub region: Locality,
    pub region_end: Option<Version>,
    pub popped: Popped,
}

impl TransactionState<'_> {
    pub fn open(&self, program: &mut Program) -> Slot {
        let begin = self.begin;
        let end = after(self.history.recover_at.expect("the epoch has ended"));
        match self.history.sets.is_empty() {
            true => {
                program.report(Event::info(c"TLogPeekTxsNoLogs"));
                let tag = Tag::TRANSACTION_STATE;
                program.open(self.history.nothing(tag, begin, Pace::Sequential))
            }
            false => {
                let region_end = self.region_end.map_or(-1, |version| version.0);
                let discardable = self.popped == Popped::Discardable;
                let event = Event::info(c"TLogPeekTxs")
                    .detail(c"Begin", begin.0)
                    .detail(c"End", end.0)
                    .detail(c"LocalEnd", region_end)
                    .detail(c"PeekLocality", i64::from(self.region.0))
                    .detail(c"CanDiscardPopped", i64::from(discardable));
                program.report(event);
                let attempt = match self.origin(end) {
                    Origin::Everywhere => Err(Removed),
                    Origin::Region => self.read_region(end, program),
                    Origin::RegionUntil(region_end) => self.read_both(region_end, end, program),
                };
                attempt.unwrap_or_else(|Removed| self.read_everywhere(end, program))
            }
        }
    }

    fn origin(&self, end: Version) -> Origin {
        let region_end = self
            .region_end
            .filter(|region_end| self.region.0 >= 0 && *region_end > self.begin);
        match region_end {
            None => Origin::Everywhere,
            Some(region_end) if region_end >= end => Origin::Region,
            Some(region_end) => Origin::RegionUntil(region_end),
        }
    }

    fn tags(&self) -> impl Iterator<Item = Tag> + use<> {
        let History {
            sets,
            old,
            transaction_state_tags,
            ..
        } = self.history;
        let old_counts = old
            .iter()
            .map(|generation| generation.transaction_state_tags);
        let count = old_counts.fold(*transaction_state_tags, usize::max);
        let unpartitioned = [sets]
            .into_iter()
            .chain(old.iter().map(|generation| &generation.sets))
            .any(|sets| sets[0].format < LogFormat::WITH_PARTITIONED_TRANSACTION_STATE);
        (0..count)
            .map(|id| Tag {
                locality: Locality::TRANSACTION_STATE,
                id: id as u16,
            })
            .chain(unpartitioned.then_some(Tag::TRANSACTION_STATE))
    }

    fn read_everywhere(&self, end: Version, program: &mut Program) -> Slot {
        let begin = self.begin;
        let parts = self
            .tags()
            .map(|tag| self.everywhere(Stretch { tag, begin, end }, program))
            .collect();
        program.open(gathered(parts, begin, end, self.popped))
    }

    fn read_region(&self, end: Version, program: &mut Program) -> Result<Slot, Removed> {
        let begin = self.begin;
        let parts = self
            .tags()
            .map(|tag| self.regional(Stretch { tag, begin, end }, program))
            .collect::<Result<_, Removed>>()?;
        Ok(program.open(gathered(parts, begin, end, self.popped)))
    }

    fn read_both(
        &self,
        region_end: Version,
        end: Version,
        program: &mut Program,
    ) -> Result<Slot, Removed> {
        let begin = self.begin;
        let halves = self
            .tags()
            .map(|tag| {
                let older = Stretch {
                    tag,
                    begin,
                    end: region_end,
                };
                let newer = Stretch {
                    tag,
                    begin: region_end,
                    end,
                };
                let older = self.regional(older, program)?;
                Ok((older, self.everywhere(newer, program)))
            })
            .collect::<Result<Vec<_>, Removed>>()?;
        let (older, newer) = halves.into_iter().unzip();
        let older = program.open(gathered(older, begin, region_end, self.popped));
        let newer = program.open(gathered(newer, region_end, end, Popped::Kept));
        Ok(program.open(Cursor::Chain {
            links: vec![newer, older],
            ends: vec![region_end],
        }))
    }

    fn everywhere(&self, stretch: Stretch, program: &mut Program) -> Slot {
        Everywhere {
            history: self.history,
            stretch,
            pace: Pace::Parallel,
        }
        .open(program)
    }

    fn regional(&self, stretch: Stretch, program: &mut Program) -> Result<Slot, Removed> {
        Regional::new(self.history, stretch, self.region, Fidelity::Quorum).open(program)
    }
}

fn gathered(parts: Vec<Slot>, begin: Version, end: Version, popped: Popped) -> Cursor {
    Cursor::Gather {
        parts,
        begin,
        end,
        gathering: popped.gathering(),
    }
}
