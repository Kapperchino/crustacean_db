use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};

use crate::manifest::Restorable;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Init,
    StartingMigrator,
    LoadingManifest,
    LoadedManifest,
    CopyingData,
    ApplyingLogs,
    Done,
    Error,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Readiness {
    Waiting,
    Ready,
    Overtaken,
}

impl Phase {
    pub fn new(stored: u32) -> Option<Self> {
        match stored {
            0 => Some(Self::Init),
            1 => Some(Self::StartingMigrator),
            2 => Some(Self::LoadingManifest),
            3 => Some(Self::LoadedManifest),
            4 => Some(Self::CopyingData),
            5 => Some(Self::ApplyingLogs),
            6 => Some(Self::Done),
            7 => Some(Self::Error),
            _ => None,
        }
    }

    pub fn readiness(self) -> Readiness {
        match self {
            Self::LoadedManifest => Readiness::Ready,
            Self::CopyingData | Self::ApplyingLogs => Readiness::Overtaken,
            Self::Init
            | Self::StartingMigrator
            | Self::LoadingManifest
            | Self::Done
            | Self::Error => Readiness::Waiting,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Granule {
    pub range: KeyRange,
    pub contents: Restorable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Copying {
    Unfinished,
    Finished,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Progress {
    pub percent: i64,
    pub copying: Copying,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Remainder {
    None,
    More,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Splits {
    pub keys: Vec<Bytes>,
    pub remainder: Remainder,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Logs {
    pub first: Version,
    pub last: Version,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Replay {
    Unneeded,
    Missing,
    Uncovered { granule: usize, before: Vec<usize> },
    Needed(Vec<usize>),
}

#[derive(Clone, Debug, Default)]
pub struct Migration(Vec<Granule>);

impl Migration {
    pub fn new(granules: Vec<Granule>) -> Self {
        Self(granules)
    }

    pub fn granule(&self, index: usize) -> &Granule {
        &self.0[index]
    }

    pub fn latest(&self) -> Version {
        self.0
            .iter()
            .map(|granule| granule.contents.version)
            .fold(Version(0), Version::max)
    }

    fn within(&self, range: &KeyRange) -> impl Iterator<Item = &Granule> {
        self.0.iter().filter(move |granule| {
            range.begin() <= granule.range.begin() && granule.range.end() <= range.end()
        })
    }

    pub fn bytes(&self, range: &KeyRange) -> i64 {
        self.within(range)
            .map(|granule| granule.contents.bytes)
            .sum()
    }

    pub fn progress(&self, whole: &KeyRange, unfinished: &[KeyRange]) -> Option<Progress> {
        let total = self.bytes(whole);
        let left: i64 = unfinished.iter().map(|range| self.bytes(range)).sum();
        ((total - left) * 100)
            .checked_div(total)
            .map(|percent| Progress {
                percent,
                copying: match left {
                    0 => Copying::Finished,
                    _ => Copying::Unfinished,
                },
            })
    }

    pub fn splits(&self, range: &KeyRange, least: i64, most: usize) -> Splits {
        let mut keys = self
            .within(range)
            .scan(0, |gathered, granule| {
                let bytes = *gathered + granule.contents.bytes;
                let enough = bytes >= least;
                *gathered = if enough { 0 } else { bytes };
                Some(enough.then(|| granule.range.end().clone()))
            })
            .flatten();
        let keys: Vec<Bytes> = keys.by_ref().take(most + 1).collect();
        let remainder = match keys.len() > most {
            true => Remainder::More,
            false => Remainder::None,
        };
        Splits { keys, remainder }
    }

    pub fn replay(&self, target: Version, logs: Logs) -> Replay {
        let behind = |granule: &Granule| granule.contents.version < target;
        let covered = logs.first..=logs.last;
        let uncovered = self
            .0
            .iter()
            .position(|granule| !covered.contains(&granule.contents.version));
        let current = target < logs.last && !self.0.iter().any(behind);
        let lagging = |granules: usize| -> Vec<usize> {
            (0..granules)
                .filter(|index| behind(&self.0[*index]))
                .collect()
        };
        match (current, target < logs.first, uncovered) {
            (true, ..) => Replay::Unneeded,
            (_, true, _) => Replay::Missing,
            (_, _, Some(granule)) => Replay::Uncovered {
                granule,
                before: lagging(granule),
            },
            (_, _, None) => Replay::Needed(lagging(self.0.len())),
        }
    }
}
