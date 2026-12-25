use std::ops::Range;

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::fault::Fault;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Placed {
    pub version: Version,
    pub length: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Start {
    Snapshot,
    Changes(Version),
    Cheapest(Version),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Purpose {
    Read,
    Summary,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Selection {
    pub snapshot: Option<usize>,
    pub deltas: Range<usize>,
    pub included: Option<Version>,
    pub delta_bytes: i64,
}

#[derive(Clone, Copy)]
pub struct Shelf<'a> {
    snapshots: &'a [Placed],
    deltas: &'a [Placed],
}

struct Opening {
    snapshot: Option<usize>,
    first_delta: usize,
}

impl<'a> Shelf<'a> {
    pub fn new(snapshots: &'a [Placed], deltas: &'a [Placed]) -> Self {
        Self { snapshots, deltas }
    }

    pub fn select(
        &self,
        start: Start,
        until: Version,
        purpose: Purpose,
    ) -> Result<Selection, ErrorCode> {
        let opening = self.opening(start, until)?;
        let reached = opening
            .snapshot
            .map(|snapshot| self.snapshots[snapshot].version);
        let first = opening.first_delta;
        let earlier = self.deltas[first..]
            .iter()
            .map(|delta| delta.version)
            .take_while(|version| *version < until);
        let before = first + earlier.clone().count();
        let ascending = reached
            .into_iter()
            .chain(earlier)
            .is_sorted_by(|one, next| one < next);
        let passing = self
            .deltas
            .get(before)
            .filter(|delta| match purpose {
                Purpose::Read => before > first || reached < Some(until),
                Purpose::Summary => delta.version == until,
            })
            .map_or(before, |_| before + 1);
        let deltas = &self.deltas[first..passing];
        ascending
            .then(|| Selection {
                snapshot: opening.snapshot,
                deltas: first..passing,
                included: deltas.last().map(|delta| delta.version).or(reached),
                delta_bytes: deltas.iter().map(|delta| delta.length).sum(),
            })
            .ok_or_else(|| Fault::violated("served delta files ascend").code)
    }

    fn opening(&self, start: Start, until: Version) -> Result<Opening, ErrorCode> {
        match start {
            Start::Snapshot => self.latest_snapshot(until),
            Start::Changes(since) => Ok(self.changes(since)),
            Start::Cheapest(since) => {
                let collapsed = self.latest_snapshot(until)?;
                let changes = self.changes(since);
                Ok(match self.replaced_bytes(&changes, &collapsed) {
                    0.. => collapsed,
                    _ => changes,
                })
            }
        }
    }

    fn latest_snapshot(&self, until: Version) -> Result<Opening, ErrorCode> {
        let earlier = self
            .snapshots
            .partition_point(|snapshot| snapshot.version < until);
        let snapshot = match self.snapshots.get(earlier) {
            Some(exact) if exact.version == until => Some(earlier),
            _ => earlier.checked_sub(1),
        }
        .ok_or_else(|| Fault::violated("a snapshot precedes the version read").code)?;
        let reached = self.snapshots[snapshot].version;
        Ok(Opening {
            snapshot: Some(snapshot),
            first_delta: self.deltas_until(|version| version <= reached),
        })
    }

    fn changes(&self, since: Version) -> Opening {
        Opening {
            snapshot: None,
            first_delta: self.deltas_until(|version| version < since),
        }
    }

    fn replaced_bytes(&self, changes: &Opening, collapsed: &Opening) -> i64 {
        let replaced = changes.first_delta..collapsed.first_delta.max(changes.first_delta);
        let deltas: i64 = self.deltas[replaced].iter().map(|delta| delta.length).sum();
        let snapshot = collapsed
            .snapshot
            .map_or(0, |snapshot| self.snapshots[snapshot].length);
        deltas - snapshot
    }

    fn deltas_until(&self, precedes: impl Fn(Version) -> bool) -> usize {
        self.deltas.partition_point(|delta| precedes(delta.version))
    }
}
