use std::ops::Range;

use crustacean_core::version::Version;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Source {
    Active,
    Past,
    Purged,
}

impl Source {
    pub fn new(read: Version, active_since: Version, first_snapshot: Version) -> Self {
        match (read < active_since, read < first_snapshot) {
            (true, _) => Self::Past,
            (false, true) => Self::Purged,
            (false, false) => Self::Active,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Frontier {
    pub streamed: Version,
    pub pending_delta: Version,
    pub durable_delta: Version,
    pub pending_snapshot: Version,
    pub durable_snapshot: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C, u32)]
pub enum Wait {
    Nothing,
    Stream(Version),
    Delta(Version),
    Snapshot(Version),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Stream,
    Delta(Pending),
    Snapshot(Pending),
    Flushed { delta: Version },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Pending {
    delta: Version,
    snapshot: Version,
}

#[derive(Clone, Debug)]
pub struct Catchup {
    read: Version,
    stage: Stage,
}

impl Catchup {
    pub fn new(read: Version) -> Self {
        Self {
            read,
            stage: Stage::Stream,
        }
    }

    pub fn next(&mut self, frontier: &Frontier) -> Wait {
        let mut wait = None;
        while wait.is_none() {
            wait = self.step(frontier);
        }
        wait.unwrap_or(Wait::Nothing)
    }

    fn step(&mut self, frontier: &Frontier) -> Option<Wait> {
        let read = self.read;
        match self.stage {
            Stage::Stream if frontier.streamed < read => Some(Wait::Stream(read)),
            Stage::Stream => {
                self.stage = Stage::Delta(Pending {
                    delta: frontier.pending_delta,
                    snapshot: frontier.pending_snapshot,
                });
                None
            }
            Stage::Delta(pending) => {
                self.stage = Stage::Snapshot(pending);
                (pending.delta.min(read) > frontier.durable_delta)
                    .then_some(Wait::Delta(pending.delta))
            }
            Stage::Snapshot(pending) => {
                self.stage = Stage::Flushed {
                    delta: pending.delta,
                };
                (pending.snapshot.min(read) > frontier.durable_snapshot)
                    .then_some(Wait::Snapshot(pending.snapshot))
            }
            Stage::Flushed { delta }
                if read > frontier.durable_delta && frontier.pending_delta > delta =>
            {
                self.stage = Stage::Flushed {
                    delta: frontier.pending_delta,
                };
                Some(Wait::Delta(read.min(frontier.pending_delta)))
            }
            Stage::Flushed { .. } => Some(Wait::Nothing),
        }
    }
}

pub fn buffered<D>(
    deltas: &[D],
    version: impl Fn(&D) -> Version,
    since: Version,
    until: Version,
) -> Range<usize> {
    let start = deltas.partition_point(|delta| version(delta) < since);
    let end = deltas.partition_point(|delta| version(delta) <= until);
    start..end.max(start)
}
