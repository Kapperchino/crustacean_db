use std::collections::BTreeMap;

use bytes::Bytes;

use crate::{
    error::ErrorCode,
    mutation::Mutation,
    treap::{Measure, Treap},
    version::Version,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ByteSize(pub usize);

impl Measure<Bytes> for ByteSize {
    fn of(key: &Bytes, value: &Bytes) -> Self {
        Self(key.len() + value.len())
    }

    fn combine(&self, other: &Self) -> Self {
        Self(self.0 + other.0)
    }
}

pub type Snapshot = Treap<Bytes, ByteSize>;

pub struct VersionedStore {
    latest: Version,
    snapshots: BTreeMap<Version, Snapshot>,
}

impl VersionedStore {
    pub fn new(version: Version, snapshot: Snapshot) -> Self {
        Self {
            latest: version,
            snapshots: BTreeMap::from([(version, snapshot)]),
        }
    }

    pub fn latest(&self) -> Version {
        self.latest
    }

    pub fn at(&self, version: Version) -> Result<&Snapshot, ErrorCode> {
        (version <= self.latest)
            .then_some(version)
            .ok_or(ErrorCode::FUTURE_VERSION)
            .and_then(|version| {
                self.floor(version)
                    .map(|(_, snapshot)| snapshot)
                    .ok_or(ErrorCode::TRANSACTION_TOO_OLD)
            })
    }

    pub fn commit(&mut self, version: Version, mutations: &[Mutation]) {
        let current = self
            .floor(self.latest)
            .map(|(_, snapshot)| snapshot.clone())
            .unwrap_or_default();
        let next = mutations
            .iter()
            .fold(current, |snapshot, mutation| mutation.apply(snapshot));
        self.publish(version, next);
    }

    pub fn publish(&mut self, version: Version, snapshot: Snapshot) {
        self.snapshots.insert(version, snapshot);
        self.latest = version;
    }

    pub fn forget_before(&mut self, horizon: Version) {
        self.snapshots = self
            .floor(horizon)
            .map(|(version, _)| *version)
            .map(|base| self.snapshots.split_off(&base))
            .unwrap_or_else(|| std::mem::take(&mut self.snapshots));
    }

    fn floor(&self, version: Version) -> Option<(&Version, &Snapshot)> {
        self.snapshots.range(..=version).next_back()
    }
}
