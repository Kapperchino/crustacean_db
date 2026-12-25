use crustacean_core::interval::Interval;

use crate::{
    change::Change,
    stamp::placeholder,
    system::{METADATA_VERSION, is_system},
    tenants::{Tenants, owner},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Breach<'a> {
    Key(&'a [u8]),
    ClearEnd(&'a [u8]),
    Stamp { key: &'a [u8], offset: i32 },
    Read(Interval<'a>),
    Write(Interval<'a>),
}

#[derive(Clone, Copy, Debug)]
pub struct Scope<'a> {
    prefix: &'a [u8],
}

impl<'a> Scope<'a> {
    pub fn new(prefix: &'a [u8]) -> Self {
        Self { prefix }
    }

    pub fn breach<'b>(
        &self,
        changes: impl IntoIterator<Item = Change<'b>>,
        reads: impl IntoIterator<Item = Interval<'b>>,
        writes: impl IntoIterator<Item = Interval<'b>>,
    ) -> Option<Breach<'b>> {
        let leaves = |interval: &Interval| self.is_left_by(*interval);
        let change = changes
            .into_iter()
            .find_map(|change| self.breach_of(change));
        change
            .or_else(|| reads.into_iter().find(leaves).map(Breach::Read))
            .or_else(|| writes.into_iter().find(leaves).map(Breach::Write))
    }

    fn breach_of<'b>(&self, change: Change<'b>) -> Option<Breach<'b>> {
        let first = change.first();
        match change {
            _ if first == METADATA_VERSION => None,
            _ if !first.starts_with(self.prefix) => Some(Breach::Key(first)),
            Change::Clear(interval) => self.breach_of_end(interval.end()),
            Change::InvertedClear { end, .. } => self.breach_of_end(end),
            Change::StampKey { key, .. } => placeholder(key)
                .filter(|offset| i64::from(*offset) < self.prefix.len() as i64)
                .map(|offset| Breach::Stamp { key, offset }),
            Change::Set { .. } | Change::Update { .. } | Change::Other { .. } => None,
        }
    }

    fn breach_of_end<'b>(&self, end: &'b [u8]) -> Option<Breach<'b>> {
        Some(end)
            .filter(|end| !end.starts_with(self.prefix))
            .map(Breach::ClearEnd)
    }

    fn is_left_by(&self, interval: Interval) -> bool {
        let outside = |key: &[u8]| !key.starts_with(self.prefix);
        interval.begin() != METADATA_VERSION
            && (outside(interval.begin()) || outside(interval.end()))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Keyring {
    PerTenant,
    Shared,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Domain {
    System,
    Default,
    Tenant(i64),
}

impl Domain {
    pub fn of(change: Change, tenants: &Tenants, keyring: Keyring) -> Self {
        let first = change.first();
        match (change, keyring) {
            _ if is_system(first) => Self::System,
            (Change::Clear(_) | Change::InvertedClear { .. } | Change::Other { .. }, _)
            | (_, Keyring::Shared) => Self::Default,
            _ => owner(first)
                .filter(|id| tenants.contains(*id))
                .map_or(Self::Default, Self::Tenant),
        }
    }
}
