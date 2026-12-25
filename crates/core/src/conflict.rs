use crate::{
    interval::{Coverage, Interval},
    timeline::Timeline,
    version::Version,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claims<'a> {
    pub read_version: Version,
    pub reads: Vec<Interval<'a>>,
    pub writes: Vec<Interval<'a>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    pub horizon: Version,
    pub version: Version,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    Commit,
    Conflict(Vec<usize>),
    TooOld,
}

pub struct ConflictHistory {
    horizon: Version,
    pruned: usize,
    writes: Timeline,
}

impl ConflictHistory {
    const PRUNING_FLOOR: usize = 1_024;

    pub fn starting_at(horizon: Version) -> Self {
        Self {
            horizon,
            pruned: 0,
            writes: Timeline::default(),
        }
    }

    pub fn resolve(&mut self, window: Window, batch: &[Claims]) -> Vec<Verdict> {
        self.expire(window.horizon);
        let mut committed = Coverage::default();
        let verdicts = batch
            .iter()
            .map(|claims| {
                let verdict = self.judge(&committed, claims);
                claims
                    .writes
                    .iter()
                    .filter(|write| verdict == Verdict::Commit && !write.is_empty())
                    .for_each(|write| committed.cover(*write));
                verdict
            })
            .collect();
        self.writes.record(committed.intervals(), window.version);
        verdicts
    }

    pub fn boundaries(&self) -> usize {
        self.writes.boundaries()
    }

    fn judge(&self, committed: &Coverage, claims: &Claims) -> Verdict {
        let reads = || {
            claims
                .reads
                .iter()
                .enumerate()
                .filter(|(_, read)| !read.is_empty())
        };
        match claims.read_version < self.horizon && reads().next().is_some() {
            true => Verdict::TooOld,
            false => {
                let before: Vec<usize> = reads()
                    .filter(|(_, read)| self.writes.changed_since(**read, claims.read_version))
                    .map(|(index, _)| index)
                    .collect();
                let conflicts = match before.is_empty() {
                    true => reads()
                        .find(|(_, read)| committed.touches(**read))
                        .map(|(index, _)| index)
                        .into_iter()
                        .collect(),
                    false => before,
                };
                match conflicts.is_empty() {
                    true => Verdict::Commit,
                    false => Verdict::Conflict(conflicts),
                }
            }
        }
    }

    fn expire(&mut self, horizon: Version) {
        self.horizon = self.horizon.max(horizon);
        if self.boundaries() > Self::PRUNING_FLOOR + 2 * self.pruned {
            self.writes.forget_before(self.horizon);
            self.pruned = self.boundaries();
        }
    }
}
