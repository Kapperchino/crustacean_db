use crustacean_core::{key::KeyRange, version::Version};

use crate::tiling::Tiling;

pub const ALL_KEYS_END: bytes::Bytes = bytes::Bytes::from_static(b"\xff\xff");

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[repr(C)]
pub struct Stamp {
    pub epoch: i64,
    pub seqno: i64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u32)]
pub enum Purpose {
    #[default]
    Unknown,
    Recover,
    Merge,
    Split,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Rank {
    pub stamp: Stamp,
    pub purpose: Purpose,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Evaluation {
    pub rank: Rank,
    pub assigned: Stamp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Activity {
    Idle,
    Running,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Precedent {
    Current,
    Superseded,
    Displaced,
    Underway(Purpose),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergeProgress {
    Absent,
    Until(Version),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Verdict {
    Ignore,
    Recall,
    KeepFlushing,
    Evaluate,
    Nominate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Candidacy {
    Kept,
    Withdrawn,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Judgement {
    pub verdict: Verdict,
    pub candidacy: Candidacy,
}

#[derive(Clone, Debug)]
pub struct Evaluations(Tiling<Evaluation>);

impl Default for Evaluations {
    fn default() -> Self {
        Self(Tiling::new(Evaluation::default(), ALL_KEYS_END))
    }
}

impl Evaluations {
    pub fn record(&mut self, range: &KeyRange, evaluation: Evaluation) {
        self.0.lay(range, evaluation);
    }

    pub fn precedent(
        &self,
        range: &KeyRange,
        reported: Evaluation,
        activities: &[Activity],
    ) -> Precedent {
        self.0.touching(range).zip(activities).fold(
            Precedent::Current,
            |precedent, (tile, activity)| {
                let known = tile.value;
                let repeated = tile.range == *range && reported.rank == known.rank;
                match (precedent, repeated, reported.rank < known.rank, activity) {
                    (Precedent::Superseded | Precedent::Displaced, ..) => precedent,
                    (_, true, ..) => Precedent::Superseded,
                    (_, _, true, _) if reported.assigned < known.assigned => Precedent::Displaced,
                    (_, _, true, _) => Precedent::Superseded,
                    (_, _, _, Activity::Running) => Precedent::Underway(known.rank.purpose),
                    (_, _, _, Activity::Idle) => precedent,
                }
            },
        )
    }
}

impl Judgement {
    fn new(verdict: Verdict, candidacy: Candidacy) -> Self {
        Self { verdict, candidacy }
    }

    pub fn of_split(precedent: Precedent, merge: MergeProgress, blocked: Version) -> Self {
        match (precedent, merge) {
            (Precedent::Displaced, _) => Self::new(Verdict::Recall, Candidacy::Kept),
            (Precedent::Superseded, _) => Self::new(Verdict::Ignore, Candidacy::Kept),
            (_, MergeProgress::Until(version)) if blocked < version => {
                Self::new(Verdict::KeepFlushing, Candidacy::Kept)
            }
            (_, MergeProgress::Until(_)) | (Precedent::Underway(Purpose::Merge), _) => {
                Self::new(Verdict::Ignore, Candidacy::Kept)
            }
            (Precedent::Underway(_), _) => Self::new(Verdict::Ignore, Candidacy::Withdrawn),
            (Precedent::Current, _) => Self::new(Verdict::Evaluate, Candidacy::Withdrawn),
        }
    }

    pub fn of_candidate(precedent: Precedent) -> Self {
        match precedent {
            Precedent::Displaced => Self::new(Verdict::Recall, Candidacy::Kept),
            Precedent::Superseded => Self::new(Verdict::Ignore, Candidacy::Kept),
            Precedent::Underway(_) | Precedent::Current => {
                Self::new(Verdict::Nominate, Candidacy::Kept)
            }
        }
    }
}
