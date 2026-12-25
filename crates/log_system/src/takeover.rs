use crustacean_core::{tag::Locality, version::Version};
use crustacean_runtime::event::{Event, Severity};

use crate::history::Reach;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Site {
    Here,
    Elsewhere,
}

#[derive(Clone, Copy, Debug)]
pub struct Region {
    pub locality: Locality,
    pub reach: Reach,
    pub start: Version,
    pub site: Site,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Origin {
    pub generation: usize,
    pub set: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reduced {
    pub origin: Origin,
    pub begin: Version,
    pub end: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kept {
    Whole(usize),
    Reduced(Reduced),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Takeover {
    pub region: Locality,
    pub latest: Origin,
    pub old: Vec<Kept>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Assessment {
    pub lost: Option<Locality>,
    pub takeover: Option<Takeover>,
    pub removed: usize,
}

impl Assessment {
    pub fn of(generations: &[Vec<Region>]) -> Self {
        let old = generations.len() - 1;
        let lost = generations[0]
            .iter()
            .find(|region| {
                region.reach == Reach::Local
                    && region.locality.0 >= 0
                    && region.site == Site::Elsewhere
            })
            .map(|region| region.locality);
        let latest = lost.and_then(|lost| latest_surviving(generations, lost));
        let takeover = latest.map(|latest| Takeover::from(generations, latest));
        let kept = takeover.as_ref().map_or(0, |takeover| takeover.old.len());
        Self {
            removed: lost.map_or(0, |_| old - kept),
            lost,
            takeover,
        }
    }

    pub fn event(&self) -> Event {
        let number = |locality: Option<Locality>| locality.map_or(-1, |found| i64::from(found.0));
        let takeover = self.takeover.as_ref();
        let modified = takeover.map_or(0, |takeover| {
            let reduced = takeover.old.iter();
            1 + reduced
                .filter(|kept| matches!(kept, Kept::Reduced(_)))
                .count()
        });
        Event::new(Severity::Alarm, c"ForcedRecovery")
            .detail(c"PrimaryLocality", number(self.lost))
            .detail(
                c"RemoteLocality",
                number(takeover.map(|takeover| takeover.region)),
            )
            .detail(c"FoundRemote", i64::from(takeover.is_some()))
            .detail(c"Modified", modified)
            .detail(c"Removed", self.removed)
    }
}

impl Takeover {
    fn from(generations: &[Vec<Region>], latest: Origin) -> Self {
        let survivor = generations[latest.generation][latest.set];
        let mut newer = survivor.start;
        let older = latest.generation + 1..generations.len();
        let old = older
            .filter_map(|generation| {
                let regions = &generations[generation];
                let set = regions.iter().position(|region| {
                    region.locality == survivor.locality || region.locality == Locality::SPECIAL
                })?;
                let begin = regions[set].start;
                let end = std::mem::replace(&mut newer, begin);
                Some(match (regions[set].reach, regions.len()) {
                    (Reach::Local, 1) => Kept::Whole(generation),
                    _ => Kept::Reduced(Reduced {
                        origin: Origin { generation, set },
                        begin,
                        end,
                    }),
                })
            })
            .collect();
        Self {
            region: survivor.locality,
            latest,
            old,
        }
    }
}

fn latest_surviving(generations: &[Vec<Region>], lost: Locality) -> Option<Origin> {
    generations
        .iter()
        .enumerate()
        .find_map(|(generation, regions)| {
            let lowest = match generation {
                0 => Locality(0),
                _ => Locality::SPECIAL,
            };
            regions
                .iter()
                .position(|region| region.locality != lost && region.locality >= lowest)
                .map(|set| Origin { generation, set })
        })
}
