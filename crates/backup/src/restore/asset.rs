use std::cmp::Ordering;

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;

use crate::{
    change::{Change, Kind},
    trace::Bounds,
    uid::Uid,
};

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Rebasing(Bytes);

impl Rebasing {
    pub fn new(added: Bytes, removed: &[u8]) -> Result<Self, Fault> {
        match removed {
            [] => Ok(Self(added)),
            _ => Err(Fault::violated("no prefix is removed")),
        }
    }

    pub fn added(&self) -> &Bytes {
        &self.0
    }

    pub fn rebase(&self, key: &Bytes) -> Bytes {
        match self.0.is_empty() {
            true => key.clone(),
            false => [self.added().as_ref(), key].concat().into(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Asset {
    pub id: Uid,
    pub begin: Version,
    pub end: Version,
    pub range: KeyRange,
    pub file: i32,
    pub partition: i32,
    pub name: Bytes,
    pub offset: i64,
    pub length: i64,
    pub rebasing: Rebasing,
    pub batch: i32,
}

impl Asset {
    pub fn describe(&self) -> Bytes {
        let opening = format!(
            "UID:{} begin:{} end:{} range:{} filename:",
            self.id,
            self.begin.0,
            self.end.0,
            Bounds(&self.range)
        );
        let place = format!(
            " fileIndex:{} partitionId:{} offset:{} len:{} addPrefix:",
            self.file, self.partition, self.offset, self.length
        );
        let ending = format!(" removePrefix: BatchIndex:{}", self.batch);
        [
            opening.as_bytes(),
            &self.name,
            place.as_bytes(),
            self.rebasing.added(),
            ending.as_bytes(),
        ]
        .concat()
        .into()
    }

    pub fn covers_version(&self, version: Version) -> bool {
        (self.begin..self.end).contains(&version)
    }

    pub fn clip(&self, change: Change) -> Option<Change> {
        let (begin, end) = (self.range.begin(), self.range.end());
        let is_wanted = change.first < *end
            && match change.kind {
                Kind::CLEAR_RANGE => change.second >= *begin,
                _ => change.first >= *begin,
            };
        is_wanted.then(|| match change.kind {
            Kind::CLEAR_RANGE => Change {
                kind: change.kind,
                first: self.rebasing.rebase((&change.first).max(begin)),
                second: self.rebasing.rebase((&change.second).min(end)),
            },
            _ => Change {
                first: self.rebasing.rebase(&change.first),
                ..change
            },
        })
    }

    pub fn covers_change(&self, change: &Change) -> bool {
        let begin = self.rebasing.rebase(self.range.begin());
        let end = self.rebasing.rebase(self.range.end());
        match change.kind {
            Kind::CLEAR_RANGE => change.first >= begin && change.second <= end,
            _ => (begin..end).contains(&change.first),
        }
    }
}

impl Ord for Asset {
    fn cmp(&self, other: &Self) -> Ordering {
        self.batch
            .cmp(&other.batch)
            .then_with(|| self.file.cmp(&other.file))
            .then_with(|| self.name.cmp(&other.name))
            .then_with(|| self.offset.cmp(&other.offset))
            .then_with(|| self.length.cmp(&other.length))
            .then_with(|| self.begin.cmp(&other.begin))
            .then_with(|| self.end.cmp(&other.end))
            .then_with(|| self.range.begin().cmp(other.range.begin()))
            .then_with(|| self.range.end().cmp(other.range.end()))
            .then_with(|| self.rebasing.cmp(&other.rebasing))
    }
}

impl PartialOrd for Asset {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Asset {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Asset {}
