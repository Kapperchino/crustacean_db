use std::collections::VecDeque;

use bytes::Bytes;
use crustacean_coordination::codec::Coded;
use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;

use crate::{
    follower::Snapshot,
    followers::Reading,
    mutation::{Annotation, Change, Changes, Mutation, Versioned},
};

#[derive(Clone, Debug, Default)]
pub struct Ledger {
    snapshot: Snapshot,
    mutations: VecDeque<Versioned<Mutation>>,
    annotations: VecDeque<Versioned<Annotation>>,
    compacted: Version,
    live: Version,
    latest: Version,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Report {
    pub changes: Changes,
    pub snapshot: Snapshot,
    pub compacted: Version,
    pub latest: Version,
}

impl Coded for Report {
    fn write(&self, output: &mut Vec<u8>) {
        self.changes.write(output);
        self.snapshot.write(output);
        self.compacted.0.write(output);
        self.latest.0.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            changes: Changes::read(input)?,
            snapshot: Snapshot::read(input)?,
            compacted: Version(i64::read(input)?),
            latest: Version(i64::read(input)?),
        })
    }
}

impl Ledger {
    pub fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    pub fn latest(&self) -> Version {
        self.latest
    }

    pub fn live(&self) -> Version {
        self.live
    }

    pub fn is_outdated_by(&self, reading: &Reading) -> bool {
        let contents = &reading.contents;
        let has_news = !contents.snapshot.0.is_empty() || !contents.changes.mutations.is_empty();
        has_news && contents.version.max(reading.committed) > self.latest
    }

    pub fn replace(&mut self, snapshot: Snapshot, compacted: Version, live: Version) {
        self.snapshot = snapshot;
        self.compacted = compacted;
        self.live = self.live.max(live);
    }

    pub fn extend(
        &mut self,
        mutations: &[Versioned<Mutation>],
        annotations: &[Versioned<Annotation>],
        latest: Version,
    ) {
        self.latest = latest;
        self.mutations.extend(mutations.iter().cloned());
        self.annotations.extend(annotations.iter().cloned());
        mutations
            .iter()
            .for_each(|mutation| self.apply(&mutation.content));
    }

    pub fn compact(&mut self, version: Version) {
        forget_through(&mut self.mutations, version);
        forget_through(&mut self.annotations, version);
        self.compacted = version;
    }

    pub fn report(&self) -> Report {
        Report {
            changes: Changes {
                mutations: self.mutations.iter().cloned().collect(),
                annotations: self.annotations.iter().cloned().collect(),
            },
            snapshot: self.snapshot.clone(),
            compacted: self.compacted,
            latest: self.latest,
        }
    }

    fn apply(&mut self, mutation: &Mutation) {
        let knobs = &mut self.snapshot.0;
        match &mutation.change {
            Change::Set(knob) => knobs.insert(mutation.key.clone(), knob.clone()),
            Change::Clear => knobs.remove(&mutation.key),
        };
    }
}

fn forget_through<T>(history: &mut VecDeque<Versioned<T>>, version: Version) {
    let outdated = history
        .iter()
        .position(|entry| entry.version > version)
        .unwrap_or(history.len());
    history.drain(..outdated);
}
