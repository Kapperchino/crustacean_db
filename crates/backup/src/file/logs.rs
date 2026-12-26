use std::ops::Range;

use bytes::Bytes;
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Site},
};

use crate::{
    database::{Privilege, Row, Rows, Transaction},
    wire::{Reader, Writer},
};

pub const LOG_PREFIX: &[u8] = b"\xff\x02/blog/";
pub const LOG_RANGES: &[u8] = b"\xff/logRanges/";
pub const LATEST_VERSIONS: &[u8] = b"\xff\x02/sharedLogRangesConfig/backupLatestVersions/";
pub const DESTINATIONS: &[u8] = b"\xff\x02/sharedLogRangesConfig/destUidLookup/";
const LOG_RANGE_PROTOCOL: u64 = 0x0FDB_00B0_6201_0001;
const WIDE_ERASURE: i64 = u8::MAX as i64;
const FORGETTING_ALONE: Site = Site {
    component: "BackupAgentBase",
    number: 1,
};
const ERASING_WIDELY: Site = Site {
    component: "BackupAgentBase",
    number: 2,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Blocks {
    pub versions: i64,
    pub versions_per_hash: i64,
}

impl Blocks {
    pub fn count(self, versions: &Range<Version>) -> i64 {
        let Range { start, end } = self.indices(versions);
        (end - start).max(0)
    }

    fn indices(self, versions: &Range<Version>) -> Range<i64> {
        versions.start.0 / self.versions..(versions.end.0 + self.versions - 1) / self.versions
    }

    pub fn ranges(self, prefix: &[u8], versions: &Range<Version>) -> Result<Vec<KeyRange>, Fault> {
        self.indices(versions)
            .map(|block| {
                let begin = versions.start.0.max(block * self.versions);
                let end = versions.end.0.min((block + 1) * self.versions);
                let hash = hashed((block * self.versions / self.versions_per_hash) as u32);
                hashed_range(prefix, hash, begin..end)
            })
            .collect()
    }
}

fn hashed_range(prefix: &[u8], hash: u8, versions: Range<i64>) -> Result<KeyRange, Fault> {
    let [begin, end] = [versions.start, versions.end]
        .map(|version| Bytes::from([prefix, &[hash], &version.to_be_bytes()].concat()));
    KeyRange::new(begin, end).map_err(Fault::genuine)
}

pub fn hashed_key(prefix: &[u8], version: Version, versions_per_hash: i64) -> Bytes {
    let hash = hashed(((version.0 - 1) / versions_per_hash) as u32);
    [prefix, &[hash], &version.0.to_be_bytes()].concat().into()
}

pub fn hashed(word: u32) -> u8 {
    const START: u32 = 0xdead_beef_u32.wrapping_add(4);
    let mixed = |onto: u32, by: u32, turn: u32| (onto ^ by).wrapping_sub(by.rotate_left(turn));
    let a = START.wrapping_add(word);
    let c = mixed(START, START, 14);
    let a = mixed(a, c, 11);
    let b = mixed(START, a, 25);
    let c = mixed(c, b, 16);
    let a = mixed(a, c, 4);
    let b = mixed(b, a, 14);
    mixed(c, b, 24) as u8
}

pub fn log_prefix(destination: &[u8]) -> Bytes {
    [LOG_PREFIX, destination].concat().into()
}

pub fn start_logging(
    transaction: &impl Transaction,
    range: &KeyRange,
    destination: &Bytes,
) -> Result<(), Fault> {
    let key = [LOG_RANGES, destination, range.begin()].concat();
    let value = Writer::default()
        .u64(LOG_RANGE_PROTOCOL)
        .text(range.end())
        .text(&log_prefix(destination))
        .finish();
    transaction.set(&key, &value)
}

pub struct Erasure<'a> {
    pub job: &'a [u8],
    pub destination: &'a [u8],
    pub until: Option<Version>,
    pub versions_per_hash: i64,
    pub rows: usize,
}

struct Reach {
    from: Version,
    until: Version,
    sharing: Sharing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sharing {
    Unread,
    ReadByOthers,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Company {
    Alone,
    Shared,
}

struct Subscriber<'a> {
    job: &'a [u8],
    version: Version,
}

impl Erasure<'_> {
    pub async fn perform(
        &self,
        host: &impl Host,
        transaction: &impl Transaction,
    ) -> Result<(), Fault> {
        match self.destination.is_empty() {
            true => Ok(()),
            false => self.erase(host, transaction).await,
        }
    }

    async fn erase(&self, host: &impl Host, transaction: &impl Transaction) -> Result<(), Fault> {
        transaction.claim(Privilege::LockAware)?;
        transaction.claim(Privilege::SystemKeys)?;
        let versions = self.latest_versions();
        let found = Vec::from(transaction.scan(&versions, self.rows).await?);
        match self.reach(&found)? {
            None => Ok(()),
            Some(reach) => {
                let company = match found.len() {
                    1 => Company::Alone,
                    _ => Company::Shared,
                };
                self.clear(host, transaction, &reach, company)?;
                match (self.until, company) {
                    (None, Company::Alone) => self.forget_destination(transaction).await,
                    _ => Ok(()),
                }
            }
        }
    }

    fn latest_versions(&self) -> KeyRange {
        KeyRange::starting_with([LATEST_VERSIONS, self.destination].concat().into())
    }

    fn reach(&self, found: &[Row]) -> Result<Option<Reach>, Fault> {
        let prefix = LATEST_VERSIONS.len() + self.destination.len();
        let readers = found
            .iter()
            .map(|row| {
                Ok(Subscriber {
                    job: &row.key[prefix..],
                    version: Reader::new(&row.value).version()?,
                })
            })
            .collect::<Result<Vec<_>, Fault>>()?;
        let own = readers.iter().find(|reader| reader.job == self.job);
        Ok(own
            .map(|own| own.version)
            .filter(|from| *from != crate::keys::INVALID)
            .map(|from| {
                let others = || readers.iter().filter(|reader| reader.job != self.job);
                let until = others()
                    .map(|reader| reader.version)
                    .take_while(|version| *version > from)
                    .chain(self.until)
                    .min()
                    .unwrap_or(Version(i64::MAX));
                let sharing = match others().any(|reader| reader.version <= from) {
                    true => Sharing::ReadByOthers,
                    false => Sharing::Unread,
                };
                Reach {
                    from,
                    until,
                    sharing,
                }
            }))
    }

    fn clear(
        &self,
        host: &impl Host,
        transaction: &impl Transaction,
        reach: &Reach,
        company: Company,
    ) -> Result<(), Fault> {
        let is_partial = self.until.is_some()
            || company == Company::Shared
            || host.misbehaves(FORGETTING_ALONE, Odds::Usual);
        match is_partial {
            true => {
                self.advance(transaction, company)?;
                match reach.sharing {
                    Sharing::ReadByOthers => Ok(()),
                    Sharing::Unread => self
                        .unread(host, reach)?
                        .iter()
                        .try_for_each(|range| transaction.clear(range)),
                }
            }
            false => [
                self.latest_versions(),
                KeyRange::starting_with(log_prefix(self.destination)),
                self.logging(),
            ]
            .iter()
            .try_for_each(|range| transaction.clear(range)),
        }
    }

    fn logging(&self) -> KeyRange {
        KeyRange::starting_with([LOG_RANGES, self.destination].concat().into())
    }

    fn advance(&self, transaction: &impl Transaction, company: Company) -> Result<(), Fault> {
        let own = [LATEST_VERSIONS, self.destination, self.job].concat();
        match (self.until, company) {
            (Some(Version(until)), _) => transaction.set(&own, &until.to_le_bytes()),
            (None, Company::Shared) => transaction.clear(&KeyRange::single(own.into())),
            (None, Company::Alone) => {
                transaction.clear(&KeyRange::single(own.into()))?;
                transaction.clear(&self.logging())
            }
        }
    }

    fn unread(&self, host: &impl Host, reach: &Reach) -> Result<Vec<KeyRange>, Fault> {
        let prefix = log_prefix(self.destination);
        let blocks = (reach.until.0 - reach.from.0) / self.versions_per_hash;
        let is_wide = blocks >= WIDE_ERASURE || host.misbehaves(ERASING_WIDELY, Odds::Usual);
        match is_wide {
            true => (0..=u8::MAX)
                .map(|hash| hashed_range(&prefix, hash, 0..reach.until.0))
                .collect(),
            false => Blocks {
                versions: self.versions_per_hash,
                versions_per_hash: self.versions_per_hash,
            }
            .ranges(&prefix, &(reach.from..reach.until)),
        }
    }

    async fn forget_destination(&self, transaction: &impl Transaction) -> Result<(), Fault> {
        let known = KeyRange::starting_with(Bytes::from_static(DESTINATIONS));
        let found: Rows = transaction.scan(&known, self.rows).await?;
        Vec::from(found)
            .into_iter()
            .filter(|row| row.value == self.destination)
            .try_for_each(|row| transaction.clear(&KeyRange::single(row.key)))
    }
}
