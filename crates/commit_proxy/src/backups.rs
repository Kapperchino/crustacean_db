use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, interval::Interval, key::KeyRange};

use crate::{
    fields::Fields,
    regions::{Clip, Regions},
    system::{BACKUP_RANGES, METACLUSTER_REGISTRATION, METADATA_VERSION, SYSTEM_BEGIN, Subspace},
    uid::Uid,
};

const TENANT_METADATA: Subspace = Subspace::new(b"\xff/tenant/", b"\xff/tenant0");
const REGISTRATION: Subspace = Subspace::new(
    METACLUSTER_REGISTRATION,
    b"\xff/metacluster/clusterRegistration\x00",
);
const TAG_QUOTAS: Subspace = Subspace::new(b"\xff/tagQuota/", b"\xff/tagQuota0");
const BLOB_RANGES: Subspace = Subspace::new(b"\xff\x02/blobRange/", b"\xff\x02/blobRange0");
const ORDINARY: Subspace = Subspace::new(b"", SYSTEM_BEGIN);

pub const BACKED_UP_SYSTEM_KEYS: [Subspace; 4] =
    [TENANT_METADATA, REGISTRATION, TAG_QUOTAS, BLOB_RANGES];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackupRange {
    pub range: KeyRange,
    pub destination: Bytes,
}

impl BackupRange {
    pub fn decode(key: &[u8], value: &[u8]) -> Result<Self, ErrorCode> {
        let begin = &key[BACKUP_RANGES.prefix().len() + Uid::LEN..];
        let mut fields = Fields::versioned(value);
        let (end, destination) = (fields.text(), fields.text());
        let range = KeyRange::new(Bytes::copy_from_slice(begin), Bytes::copy_from_slice(end))?;
        Ok(Self {
            range,
            destination: Bytes::copy_from_slice(destination),
        })
    }
}

pub struct Backups {
    destinations: Regions<BTreeSet<Bytes>>,
}

impl Default for Backups {
    fn default() -> Self {
        Self {
            destinations: Regions::everywhere(BTreeSet::new()),
        }
    }
}

impl Backups {
    fn metadata_version() -> KeyRange {
        KeyRange::single(Bytes::from_static(METADATA_VERSION))
    }

    pub fn regions(&self) -> usize {
        self.destinations.count()
    }

    pub fn add(&mut self, backup: &BackupRange) {
        for range in [&backup.range, &Self::metadata_version()] {
            self.destinations.carve(range).for_each(|destinations| {
                destinations.insert(backup.destination.clone());
            });
        }
    }

    pub fn remove(&mut self, backup: &BackupRange) {
        self.withdraw(&backup.range, &backup.destination);
        let still_used = [ORDINARY]
            .iter()
            .chain(&BACKED_UP_SYSTEM_KEYS)
            .flat_map(|keys| self.destinations.within(keys.interval()))
            .any(|destinations| destinations.contains(&backup.destination));
        if !still_used {
            self.withdraw(&Self::metadata_version(), &backup.destination);
        }
    }

    pub fn coalesce(&mut self) {
        self.destinations.coalesce();
    }

    pub fn assert_coalesced(&self) {
        self.destinations.assert_coalesced();
    }

    pub fn at(&self, key: &[u8]) -> &BTreeSet<Bytes> {
        self.destinations.at(key)
    }

    pub fn clipped<'a>(
        &'a self,
        interval: Interval<'a>,
    ) -> impl Iterator<Item = Clip<'a, BTreeSet<Bytes>>> {
        self.destinations.clipped(interval)
    }

    fn withdraw(&mut self, range: &KeyRange, destination: &Bytes) {
        self.destinations.carve(range).for_each(|destinations| {
            destinations.remove(destination);
        });
    }
}
