use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, prefixed, successor},
    protocol::{Direction, RangeQuery, Row},
    selector::{Anchor, KeySelector},
    store::Snapshot,
    system::TENANT_MAP,
    version::Version,
};
use crustacean_wire::interface::common::{NO_TENANT, TenantInfo};

use crate::{
    query::{Page, read_range, split_points},
    service::Moment,
};

const LAST_KEY: &[u8] = b"\xff\xff";

pub fn tenant_record(id: i64) -> Bytes {
    [TENANT_MAP, &id.to_be_bytes()].concat().into()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    direction: Direction,
    rows: usize,
    bytes: usize,
}

impl Limits {
    pub fn new(rows: i32, bytes: usize) -> Self {
        Self {
            direction: match rows {
                0.. => Direction::Forward,
                _ => Direction::Reverse,
            },
            rows: rows.unsigned_abs() as usize,
            bytes,
        }
    }

    pub fn direction(self) -> Direction {
        self.direction
    }
}

enum Place {
    Before(i64),
    At(Bytes),
    After(i64),
}

pub struct Scene {
    pub version: Version,
    snapshot: Snapshot,
    prefix: Bytes,
    territory: KeyRange,
}

impl Scene {
    pub fn new(moment: Moment, tenant: &TenantInfo) -> Result<Self, ErrorCode> {
        let Moment { version, snapshot } = moment;
        let prefix = match tenant.id {
            NO_TENANT => Ok(Bytes::new()),
            id => snapshot
                .get(&tenant_record(id))
                .map(|_| Bytes::copy_from_slice(&id.to_be_bytes()))
                .ok_or(ErrorCode::TENANT_NOT_FOUND),
        }?;
        Ok(Self {
            version,
            snapshot,
            territory: KeyRange::until_key(Bytes::from_static(LAST_KEY)).prefixed(&prefix),
            prefix,
        })
    }

    pub fn territory(&self) -> &KeyRange {
        &self.territory
    }

    pub fn get(&self, key: &Bytes) -> Option<&Bytes> {
        self.snapshot.get(&prefixed(&self.prefix, key))
    }

    pub fn vital_keys(&self, key: &Bytes) -> Vec<Bytes> {
        let tenant = Some(&self.prefix)
            .filter(|prefix| !prefix.is_empty())
            .map(|prefix| [TENANT_MAP, prefix].concat().into());
        [prefixed(&self.prefix, key)]
            .into_iter()
            .chain(tenant)
            .collect()
    }

    pub fn resolve(&self, selector: &KeySelector) -> KeySelector {
        let near = |key: &Bytes, offset: i64| KeySelector {
            key: self.relative(key),
            anchor: Anchor::BeforeKey,
            offset: i32::try_from(offset).unwrap_or(i32::MAX),
        };
        match self.locate(selector) {
            Place::Before(offset) => near(self.territory.begin(), offset),
            Place::At(key) => KeySelector {
                key: self.relative(&key),
                anchor: Anchor::AfterKey,
                offset: 0,
            },
            Place::After(offset) => near(self.territory.end(), offset),
        }
    }

    pub fn between(&self, begin: &KeySelector, end: &KeySelector) -> Result<KeyRange, ErrorCode> {
        let [begin, end] = [self.boundary(begin)?, self.boundary(end)?];
        Ok(self.territory.since(&begin).until(&end))
    }

    pub fn page(&self, range: &KeyRange, limits: Limits) -> Page {
        read_range(
            &self.snapshot,
            &RangeQuery {
                range: range.clone(),
                direction: limits.direction,
                row_limit: limits.rows,
                byte_limit: limits.bytes,
            },
        )
    }

    pub fn relative_rows(&self, rows: Vec<Row>) -> Vec<Row> {
        rows.into_iter()
            .map(|Row { key, value }| Row {
                key: self.relative(&key),
                value,
            })
            .collect()
    }

    pub fn within(&self, range: &KeyRange) -> KeyRange {
        range.prefixed(&self.prefix)
    }

    pub fn size(&self, range: &KeyRange) -> i64 {
        self.snapshot.range(range).measure().0 as i64
    }

    pub fn split_points(&self, range: &KeyRange, chunk: usize) -> Vec<Bytes> {
        split_points(&self.snapshot, range, chunk)
            .iter()
            .filter(|key| range.contains(key) && *key != range.begin())
            .map(|key| self.relative(key))
            .collect()
    }

    pub fn meets_foreign_tenants(&self, range: &KeyRange) -> bool {
        let tenants = KeyRange::starting_with(Bytes::from_static(TENANT_MAP));
        self.prefix.is_empty()
            && self.snapshot.within(&tenants).any(|tenant| {
                let space = KeyRange::starting_with(tenant.key.slice(TENANT_MAP.len()..));
                space.begin() < range.end() && range.begin() < space.end()
            })
    }

    fn relative(&self, key: &Bytes) -> Bytes {
        key.slice(self.prefix.len()..)
    }

    fn boundary(&self, selector: &KeySelector) -> Result<Bytes, ErrorCode> {
        match (selector.anchor, selector.offset) {
            (Anchor::BeforeKey, 1) => Ok(prefixed(&self.prefix, &selector.key)),
            _ => match self.locate(selector) {
                Place::At(key) => Ok(key),
                Place::After(1) => Ok(self.territory.end().clone()),
                Place::Before(_) | Place::After(_) => Err(ErrorCode::WRONG_SHARD_SERVER),
            },
        }
    }

    fn locate(&self, selector: &KeySelector) -> Place {
        let key = prefixed(&self.prefix, &selector.key);
        let anchor = match selector.anchor {
            Anchor::BeforeKey => key,
            Anchor::AfterKey => successor(&key),
        };
        let [first, last, preceding] = [self.territory.begin(), self.territory.end(), &anchor]
            .map(|key| self.snapshot.rank(key) as i64);
        let target = preceding + i64::from(selector.offset);
        match (target - first, target - last) {
            (before @ ..=0, _) => Place::Before(before),
            (_, after @ 1..) => Place::After(after),
            _ => self
                .snapshot
                .nth(target as usize - 1)
                .map_or(Place::After(1), |entry| Place::At(entry.key.clone())),
        }
    }
}
