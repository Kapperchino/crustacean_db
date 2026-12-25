use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    range_map::RangeMap,
    version::Version,
};
use crustacean_runtime::fault::Fault;

use crate::{
    evaluation::MergeProgress,
    lineage::GranuleId,
    territory::USER_KEYS_END,
    tiling::{Tile, Tiling},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Identity {
    pub id: GranuleId,
    pub since: Version,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub range: KeyRange,
    pub granule: Identity,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Unmergeable,
    Nominated(Identity),
    Eligible(Identity),
    Merging,
}

impl State {
    fn granule(&self) -> Option<Identity> {
        match self {
            Self::Nominated(granule) | Self::Eligible(granule) => Some(*granule),
            Self::Unmergeable | Self::Merging => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
enum Merge {
    #[default]
    Absent,
    Planned,
    Until(Version),
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Limits {
    pub granules: usize,
    pub key_bytes: usize,
    pub granule_bytes: i64,
    pub written_per_ksec: i64,
}

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Weight {
    pub bytes: i64,
    pub written_per_ksec: i64,
}

#[derive(Clone, Debug)]
pub struct Window {
    limits: Limits,
    key_bytes: usize,
    gathered: Vec<Candidate>,
}

impl Window {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            key_bytes: 0,
            gathered: Vec::new(),
        }
    }

    pub fn offer(&mut self, candidate: Candidate, weight: Weight) -> Vec<Candidate> {
        let mergeable = weight.bytes < self.limits.granule_bytes
            && weight.written_per_ksec < self.limits.written_per_ksec;
        let full =
            self.gathered.len() == self.limits.granules || self.key_bytes >= self.limits.key_bytes;
        let ready = match mergeable && !full {
            true => Vec::new(),
            false => self.finish(),
        };
        if mergeable {
            let opening = match self.gathered.is_empty() {
                true => candidate.range.begin().len(),
                false => 0,
            };
            self.key_bytes += opening + candidate.range.end().len();
            self.gathered.push(candidate);
        }
        ready
    }

    pub fn finish(&mut self) -> Vec<Candidate> {
        self.key_bytes = 0;
        std::mem::take(&mut self.gathered)
    }
}

pub struct Mergers {
    states: Tiling<State>,
    merges: RangeMap<Merge, ()>,
    hard: BTreeSet<Bytes>,
    soft: BTreeSet<Bytes>,
}

impl Default for Mergers {
    fn default() -> Self {
        Self {
            states: Tiling::new(State::Unmergeable, USER_KEYS_END),
            merges: RangeMap::default(),
            hard: BTreeSet::new(),
            soft: BTreeSet::new(),
        }
    }
}

impl Mergers {
    pub fn hard_boundaries(&self) -> usize {
        self.hard.len()
    }

    pub fn soft_boundaries(&self) -> usize {
        self.soft.len()
    }

    pub fn is_hard(&self, key: &Bytes) -> bool {
        self.hard.contains(key)
    }

    pub fn reset_hard(&mut self, boundaries: impl IntoIterator<Item = Bytes>) {
        self.hard = boundaries.into_iter().collect();
    }

    pub fn enclose(&mut self, range: &KeyRange) {
        self.hard
            .extend([range.begin().clone(), range.end().clone()]);
    }

    pub fn open(&mut self, range: &KeyRange) {
        let inner = range.since(&successor(range.begin()));
        self.hard.retain(|key| !inner.contains(key));
    }

    pub fn soften(&mut self, key: Bytes) {
        self.soft.insert(key);
    }

    pub fn dissolve(&mut self, key: &Bytes) {
        self.soft.remove(key);
    }

    pub fn progress(&self, range: &KeyRange) -> MergeProgress {
        let latest = self
            .merges
            .segments(range)
            .map(|segment| segment.value)
            .max()
            .unwrap_or_default();
        match latest {
            Merge::Absent => MergeProgress::Absent,
            Merge::Planned => MergeProgress::Until(Version(0)),
            Merge::Until(version) => MergeProgress::Until(version),
        }
    }

    pub fn is_merging(&self, range: &KeyRange) -> bool {
        self.progress(range) != MergeProgress::Absent
    }

    pub fn nominate(&mut self, range: &KeyRange, granule: Identity) -> Result<(), ErrorCode> {
        let known = self.states.at(range.begin());
        let (exact, state) = (known.range == *range, *known.value);
        match (exact, state.granule(), state) {
            (true, Some(named), _) => (named == granule)
                .then_some(())
                .ok_or_else(|| Fault::violated("a merge candidate keeps its granule").code),
            (false, _, State::Merging) => Ok(()),
            _ => {
                self.states.lay(range, State::Nominated(granule));
                Ok(())
            }
        }
    }

    pub fn withdraw(&mut self, range: &KeyRange) {
        self.states.lay(range, State::Unmergeable);
    }

    pub fn survey(&mut self, most: usize) -> Vec<Vec<Candidate>> {
        let (groups, last) =
            self.states
                .all()
                .fold((Vec::new(), Vec::new()), |(mut groups, mut run), tile| {
                    if self.separates(&run, &tile, most) {
                        groups.push(std::mem::take(&mut run));
                    }
                    if let State::Eligible(granule) = tile.value {
                        run.push(Candidate {
                            range: tile.range,
                            granule: *granule,
                        });
                    }
                    (groups, run)
                });
        let nominated: Vec<Candidate> = self
            .states
            .all()
            .filter_map(|tile| match tile.value {
                State::Nominated(granule) => Some(Candidate {
                    range: tile.range,
                    granule: *granule,
                }),
                _ => None,
            })
            .collect();
        nominated.into_iter().for_each(|candidate| {
            self.states
                .lay(&candidate.range, State::Eligible(candidate.granule));
        });
        groups
            .into_iter()
            .chain([last])
            .filter(|run: &Vec<Candidate>| run.len() >= 2)
            .collect()
    }

    fn separates(&self, run: &[Candidate], next: &Tile<'_, State>, most: usize) -> bool {
        let bounded = !matches!(next.value, State::Eligible(_))
            || run.len() == most
            || self.hard.contains(next.range.begin());
        bounded
            || run.last().is_some_and(|last| {
                let soft = |key: &Bytes| self.soft.contains(key);
                (!soft(next.range.begin()) && soft(next.range.end()))
                    || (soft(last.range.begin()) && !soft(last.range.end()))
            })
    }

    pub fn may_start(&self, run: &[Candidate]) -> Result<Option<KeyRange>, ErrorCode> {
        let adjoining = run
            .windows(2)
            .all(|pair| pair[0].range.end() == pair[1].range.begin());
        let range = run
            .first()
            .zip(run.last())
            .filter(|_| run.len() >= 2)
            .map(|(first, last)| {
                KeyRange::new(first.range.begin().clone(), last.range.end().clone())
            })
            .transpose()?;
        let idle = range.as_ref().is_none_or(|range| !self.is_merging(range));
        (adjoining && idle)
            .then(|| {
                range.filter(|range| {
                    self.states
                        .touching(range)
                        .all(|tile| matches!(tile.value, State::Eligible(_)))
                })
            })
            .ok_or_else(|| Fault::violated("merging granules adjoin and are idle").code)
    }

    pub fn plan(&mut self, range: &KeyRange) {
        self.merges = self.merges.assign(range, Merge::Planned);
        self.states.lay(range, State::Merging);
    }

    pub fn persist(&mut self, range: &KeyRange, until: Version) {
        self.merges = self.merges.assign(range, Merge::Until(until));
    }

    pub fn resume(&mut self, range: &KeyRange, until: Version) -> Result<(), ErrorCode> {
        let idle = !self.is_merging(range);
        self.persist(range, until);
        self.states.lay(range, State::Merging);
        idle.then_some(())
            .ok_or_else(|| Fault::violated("a resumed merge is not running").code)
    }

    pub fn forget(&mut self, range: &KeyRange) {
        self.merges = self.merges.assign(range, Merge::Absent);
    }

    pub fn conclude(&mut self, range: &KeyRange) {
        self.forget(range);
        self.states.lay(range, State::Merging);
    }
}
