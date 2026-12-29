use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_backup::{
    database::Row,
    uid::Uid,
    wire::{Reader, Writer},
};
use crustacean_blob::{
    lineage::GranuleId,
    merging::{Candidate, Identity},
    purge::{Intent, Purge, Reach},
    territory::Standing,
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;
use crustacean_tenancy::stored::{storable, stored};
use crustacean_wire::{table, uid};

use crate::records::{PROTOCOL, after, id_of, identified, stamped_last};

pub const RANGES: &[u8] = b"\xff\x02/blobRange/";
pub const RANGES_CHANGED: &[u8] = b"\xff\x02/blobRangeChange";
pub const MERGE_BOUNDARIES: &[u8] = b"\xff\x02/bgmergebounds/";
pub const PURGES: &[u8] = b"\xff\x02/bgp/";
pub const PURGES_CHANGED: &[u8] = b"\xff\x02/bgpChange";
pub const LAST_FLUSH: &[u8] = b"\xff\x02/blobGranulesLastFlushTs";
pub const BLOBBED: &[u8] = b"1";
pub const UNBLOBBED: &[u8] = b"";
pub const PURGED: &[u8] = b"1";
pub const UNPURGED: &[u8] = b"0";

const MERGES: &[u8] = b"\xff\x02/bgmerge/";
const RANGE_LOG: &[u8] = b"\xff\x02/blobRangeLog/";
const SPLITS: &[u8] = b"\xff\x02/bgs/";
const WORKERS: &[u8] = b"\xff\x02/bwList/";
const AFFINITIES: &[u8] = b"\xff\x02/bwa/";
const BUDDY: u8 = 1;

table!(RangeChange = 9774587 => { range: KeyRange, value: Bytes });

pub fn section(prefix: &'static [u8]) -> KeyRange {
    KeyRange::starting_with(Bytes::from_static(prefix))
}

pub fn every_merge() -> KeyRange {
    section(MERGES)
}

pub fn every_split() -> KeyRange {
    section(SPLITS)
}

pub fn every_worker() -> KeyRange {
    section(WORKERS)
}

pub fn every_affinity() -> KeyRange {
    section(AFFINITIES)
}

pub fn standing(stored: &[u8]) -> Standing {
    match stored.is_empty() {
        true => Standing::Outside,
        false => Standing::Blobbed,
    }
}

pub fn range_log_key(version: Version) -> Bytes {
    Writer::starting_with(RANGE_LOG)
        .bytes(&version.0.to_be_bytes())
        .finish()
}

pub fn noted_change(range: &KeyRange, value: &'static [u8]) -> Row {
    let change = RangeChange {
        range: range.clone(),
        value: Bytes::from_static(value),
    };
    Row {
        key: stamped_last(Writer::starting_with(RANGE_LOG)),
        value: storable(&change),
    }
}

pub fn noted_intent(intent: &Intent) -> Row {
    let force = match intent.purge.reach {
        Reach::Expired => 0,
        Reach::Everything => 1,
    };
    let value = Writer::default()
        .u64(PROTOCOL)
        .version(intent.purge.until)
        .range(&intent.range)
        .bytes(&[force]);
    Row {
        key: stamped_last(Writer::starting_with(PURGES)),
        value: value.finish(),
    }
}

pub fn range_log_since(version: Version) -> Result<KeyRange, Fault> {
    KeyRange::new(range_log_key(version), section(RANGE_LOG).end().clone()).map_err(Fault::genuine)
}

pub fn range_log_until(version: Version) -> Result<KeyRange, Fault> {
    KeyRange::new(Bytes::from_static(RANGE_LOG), range_log_key(version)).map_err(Fault::genuine)
}

pub fn placed(prefix: &[u8], key: &[u8]) -> Bytes {
    [prefix, key].concat().into()
}

pub fn unplaced(prefix: &[u8], key: &Bytes) -> Result<Bytes, Fault> {
    match key.starts_with(prefix) {
        true => Ok(key.slice(prefix.len()..)),
        false => Err(Fault::violated("a granule record lies in its section")),
    }
}

pub fn encoded_buddy() -> Bytes {
    Writer::default().u64(PROTOCOL).bytes(&[BUDDY]).finish()
}

pub fn merge_key(granule: GranuleId) -> Bytes {
    identified(MERGES, &[granule])
}

pub fn decoded_intent(stored: &[u8]) -> Result<Intent, Fault> {
    let mut reader = Reader::versioned(stored)?;
    let until = reader.version()?;
    let range = reader.range()?;
    let [force] = reader.array()?;
    Ok(Intent {
        range,
        purge: Purge {
            until,
            reach: match force {
                0 => Reach::Expired,
                _ => Reach::Everything,
            },
        },
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Affinity {
    pub worker: Uid,
    pub predecessor: Uid,
}

impl Affinity {
    pub fn decoded(row: &Row) -> Result<Self, Fault> {
        let predecessor: uid::Uid = stored(&row.value)?;
        Ok(Self {
            worker: Uid::read(&mut after(AFFINITIES, &row.key)?)?,
            predecessor: Uid([predecessor.first, predecessor.second]),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Merge {
    pub granule: GranuleId,
    pub range: KeyRange,
    pub since: Version,
    pub parents: Vec<Candidate>,
}

impl Merge {
    pub fn encoded(range: &KeyRange, parents: &[Candidate]) -> Bytes {
        let count = parents.len() as i32;
        let writer = Writer::default().u64(PROTOCOL).range(range).i32(count);
        let writer = parents
            .iter()
            .flat_map(|parent| parent.granule.id.0)
            .fold(writer, Writer::u64);
        let writer = parents
            .iter()
            .map(|parent| parent.range.begin())
            .chain(parents.last().map(|parent| parent.range.end()))
            .fold(writer.i32(count + 1), |writer, key| writer.text(key));
        stamped_last(parents.iter().fold(writer.i32(count), |writer, parent| {
            writer.version(parent.granule.since)
        }))
    }

    pub fn decoded(row: &Row) -> Result<Self, Fault> {
        let granule = id_of(&mut after(MERGES, &row.key)?)?;
        let mut reader = Reader::versioned(&row.value)?;
        let range = reader.range()?;
        let granules = (0..reader.i32()?)
            .map(|_| id_of(&mut reader))
            .collect::<Result<Vec<_>, _>>()?;
        let boundaries = (0..reader.i32()?)
            .map(|_| reader.text().map(Bytes::copy_from_slice))
            .collect::<Result<Vec<_>, _>>()?;
        let versions = (0..reader.i32()?)
            .map(|_| reader.version())
            .collect::<Result<Vec<_>, _>>()?;
        let since = reader.array().map(i64::from_be_bytes).map(Version)?;
        let consistent = granules.len() + 1 == boundaries.len()
            && granules.len() == versions.len()
            && since >= Version(0);
        match consistent {
            true => Ok(()),
            false => Err(Fault::violated("a merge names each of its parents")),
        }?;
        let parents = granules
            .into_iter()
            .zip(versions)
            .zip(boundaries.windows(2))
            .map(|((id, since), ends)| {
                KeyRange::new(ends[0].clone(), ends[1].clone())
                    .map(|range| Candidate {
                        range,
                        granule: Identity { id, since },
                    })
                    .map_err(Fault::genuine)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            granule,
            range,
            since,
            parents,
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SplitPoints {
    pub keys: Vec<Bytes>,
    pub buddies: BTreeSet<Bytes>,
}

impl SplitPoints {
    pub fn plain(keys: Vec<Bytes>) -> Self {
        Self {
            keys,
            buddies: BTreeSet::new(),
        }
    }

    pub fn pieces(&self) -> usize {
        self.keys.len().saturating_sub(1)
    }

    pub fn ranges(&self) -> Result<Vec<KeyRange>, Fault> {
        self.keys
            .windows(2)
            .map(|ends| KeyRange::new(ends[0].clone(), ends[1].clone()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(Fault::genuine)
    }

    pub fn dividing(self, range: &KeyRange) -> Result<Self, Fault> {
        let divides = self.keys.len() >= 2
            && self.keys.first() == Some(range.begin())
            && self.keys.last() == Some(range.end());
        match divides {
            true => Ok(self),
            false => Err(Fault::violated("split points enclose the range they split")),
        }
    }
}
