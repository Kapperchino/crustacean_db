use std::collections::{BTreeSet, VecDeque};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode, key::KeyRange, range_map::RangeMap, tiling::Tiling, version::Version,
};
use crustacean_runtime::fault::Fault;

use crate::{
    evaluation::ALL_KEYS_END,
    lineage::{Ancestor, GranuleId, Record},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u32)]
pub enum Reach {
    #[default]
    Expired,
    Everything,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Purge {
    pub until: Version,
    pub reach: Reach,
}

impl Purge {
    fn conflicts_with(&self, earlier: &Self) -> bool {
        match (earlier.reach, self.reach) {
            (Reach::Everything, Reach::Expired) => earlier.until < self.until,
            (Reach::Expired, Reach::Everything) => self.until < earlier.until,
            _ => false,
        }
    }

    fn covers(&self, until: Version) -> bool {
        self.reach == Reach::Everything || until <= self.until
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Intent {
    pub range: KeyRange,
    pub purge: Purge,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Batch {
    pub taken: usize,
    pub purges: Vec<Intent>,
}

impl Batch {
    pub fn gather(intents: &[Intent]) -> Self {
        let mut planned: RangeMap<Purge, ()> = RangeMap::default();
        let mut taken = 0;
        while let Some(intent) = intents.get(taken).filter(|intent| {
            planned
                .segments(&intent.range)
                .all(|segment| !intent.purge.conflicts_with(&segment.value))
        }) {
            planned = planned.assign(&intent.range, intent.purge);
            taken += 1;
        }
        let purges = planned
            .segments(&KeyRange::until_key(ALL_KEYS_END))
            .filter(|segment| segment.value.until > Version(0))
            .map(|segment| Intent {
                range: segment.range,
                purge: segment.value,
            })
            .collect();
        Self { taken, purges }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Lead {
    place: Ancestor,
    until: Version,
    merged_into: Option<GranuleId>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Removal {
    pub granule: GranuleId,
    pub place: Ancestor,
    pub merged_into: Option<GranuleId>,
    pub after: Vec<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Trim {
    pub granule: GranuleId,
    pub range: KeyRange,
}

pub struct Excavation {
    purge: Purge,
    leads: VecDeque<Lead>,
    visited: BTreeSet<Place>,
    removals: Vec<Removal>,
    trims: Vec<Trim>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Place {
    begin: Bytes,
    since: Version,
}

impl From<&Ancestor> for Place {
    fn from(ancestor: &Ancestor) -> Self {
        Self {
            begin: ancestor.range.begin().clone(),
            since: ancestor.since,
        }
    }
}

impl Excavation {
    pub fn new(purge: Purge) -> Self {
        Self {
            purge,
            leads: VecDeque::new(),
            visited: BTreeSet::new(),
            removals: Vec::new(),
            trims: Vec::new(),
        }
    }

    pub fn begin_at(&mut self, active: Ancestor) {
        self.visited.insert(Place::from(&active));
        self.leads.push_back(Lead {
            place: active,
            until: Version(i64::MAX),
            merged_into: None,
        });
    }

    pub fn wanted(&self) -> Option<&Ancestor> {
        self.leads.front().map(|lead| &lead.place)
    }

    pub fn visited(&self) -> usize {
        self.visited.len()
    }

    pub fn supply(&mut self, record: Option<Record>) -> Result<(), ErrorCode> {
        let lead = self
            .leads
            .pop_front()
            .ok_or_else(|| Fault::violated("a granule was wanted").code)?;
        record
            .into_iter()
            .for_each(|record| self.examine(&lead, &record));
        Ok(())
    }

    fn examine(&mut self, lead: &Lead, record: &Record) {
        match (
            self.purge.covers(lead.until),
            lead.place.since < self.purge.until,
        ) {
            (true, _) => self.removals.push(Removal {
                granule: record.id,
                place: lead.place.clone(),
                merged_into: lead.merged_into,
                after: Vec::new(),
            }),
            (false, true) => self.trims.push(Trim {
                granule: record.id,
                range: lead.place.range.clone(),
            }),
            (false, false) => {}
        }
        let merged_into = (record.parents().len() > 1).then_some(record.id);
        for parent in record.parents() {
            if self.visited.insert(Place::from(parent)) {
                self.leads.push_back(Lead {
                    place: parent.clone(),
                    until: lead.place.since,
                    merged_into,
                });
            }
        }
    }

    pub fn trims(&self) -> impl Iterator<Item = &Trim> {
        self.trims.iter().rev()
    }

    pub fn removals(&self) -> Result<Vec<Removal>, ErrorCode> {
        let mut ordered = self.removals.clone();
        ordered.sort_by_key(|removal| removal.place.since);
        let mut latest: Tiling<Option<usize>> = Tiling::new(None, ALL_KEYS_END);
        let after: Vec<Vec<usize>> = ordered
            .iter()
            .enumerate()
            .map(|(index, removal)| {
                let parents = latest
                    .touching(&removal.place.range)
                    .filter_map(|tile| *tile.value)
                    .collect();
                latest.lay(&removal.place.range, Some(index));
                parents
            })
            .collect();
        let oldest_first = after.iter().zip(&ordered).all(|(parents, removal)| {
            removal.place.since > Version(0)
                && parents
                    .iter()
                    .all(|parent| ordered[*parent].place.since < removal.place.since)
        });
        oldest_first
            .then(|| {
                ordered
                    .into_iter()
                    .zip(after)
                    .map(|(removal, after)| Removal { after, ..removal })
                    .collect()
            })
            .ok_or_else(|| Fault::violated("parents are purged before their children").code)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Expired {
    pub snapshots: usize,
    pub deltas: usize,
}

impl Expired {
    pub fn among(snapshots: &[Version], deltas: &[Version], until: Version) -> Option<Self> {
        let kept = snapshots.iter().rposition(|version| *version <= until)?;
        Some(Self {
            snapshots: kept,
            deltas: deltas
                .iter()
                .take_while(|version| **version <= snapshots[kept])
                .count(),
        })
    }
}
