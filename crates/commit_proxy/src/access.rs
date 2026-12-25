use bytes::Bytes;
use crustacean_core::{interval::Interval, key::KeyRange};

use crate::{
    change::{Change, Touched},
    system::{SYSTEM_KEYS, TENANTS, is_system},
    tenants::Tenants,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    UnknownOwner,
    ChangesTenants,
    InvertedClear,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Split {
    pub position: usize,
    pub clears: Vec<KeyRange>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Purpose {
    Unclear,
    ChangesTenants,
    WritesData,
}

impl Purpose {
    fn with(self, change: Change) -> Result<Self, Refusal> {
        match (self, Self::of(change)) {
            (current, Self::Unclear) => Ok(current),
            (Self::Unclear, purpose) => Ok(purpose),
            (current, purpose) if current == purpose => Ok(current),
            _ => Err(Refusal::ChangesTenants),
        }
    }

    fn of(change: Change) -> Self {
        match change {
            _ if changes_tenants(change) => Self::ChangesTenants,
            Change::Clear(_) | Change::InvertedClear { .. } => Self::Unclear,
            _ if is_system(change.first()) => Self::Unclear,
            _ => Self::WritesData,
        }
    }
}

pub fn changes_tenants(change: Change) -> bool {
    match change.touched() {
        Touched::Key(key) => key.starts_with(TENANTS.prefix()),
        Touched::Keys(interval) => TENANTS.clip(interval).is_some(),
        Touched::Nothing => false,
    }
}

pub fn is_admissible<'a>(
    tenants: &Tenants,
    written: &[i64],
    mut changes: impl Iterator<Item = Change<'a>>,
) -> bool {
    written.iter().all(|id| tenants.contains(*id))
        && (written.is_empty() || !changes.any(changes_tenants))
}

#[derive(Debug, PartialEq, Eq)]
pub struct RawAccess {
    pub tenants: Vec<i64>,
    pub splits: Vec<Split>,
}

impl RawAccess {
    pub fn check<'a>(
        tenants: &Tenants,
        changes: impl Iterator<Item = Change<'a>>,
    ) -> Result<Self, Refusal> {
        let nothing = Self {
            tenants: Vec::new(),
            splits: Vec::new(),
        };
        changes
            .enumerate()
            .try_fold(
                (nothing, Purpose::Unclear),
                |(mut access, purpose), (position, change)| {
                    access.add(tenants, position, change)?;
                    Ok((access, purpose.with(change)?))
                },
            )
            .map(|(access, _)| access)
    }

    fn add(&mut self, tenants: &Tenants, position: usize, change: Change) -> Result<(), Refusal> {
        match change {
            Change::InvertedClear { .. } => Err(Refusal::InvertedClear)?,
            Change::Clear(interval) => {
                let clears = self.split(tenants, interval);
                self.splits.push(Split { position, clears });
            }
            Change::Set { key, .. } | Change::Update { key, .. } | Change::StampKey { key, .. }
                if !is_system(key) =>
            {
                let known = change.owner().filter(|id| tenants.contains(*id));
                self.tenants.push(known.ok_or(Refusal::UnknownOwner)?);
            }
            Change::Set { .. }
            | Change::Update { .. }
            | Change::StampKey { .. }
            | Change::Other { .. } => {}
        }
        Ok(())
    }

    fn split(&mut self, tenants: &Tenants, interval: Interval) -> Vec<KeyRange> {
        let reached: Vec<_> = tenants
            .starting_at(interval.begin())
            .scan(Reach::Inside, |reach, id| {
                let keys = KeyRange::starting_with(Bytes::copy_from_slice(&id.to_be_bytes()));
                let visited = (*reach == Reach::Inside).then_some(id);
                *reach = match keys.end().as_ref() < interval.end() {
                    true => Reach::Inside,
                    false => Reach::Beyond,
                };
                visited.map(|id| (id, keys))
            })
            .collect();
        self.tenants.extend(reached.iter().map(|(id, _)| *id));
        reached
            .iter()
            .filter_map(|(_, keys)| overlap(keys.into(), interval))
            .chain(SYSTEM_KEYS.clip(interval).map(owned))
            .collect()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reach {
    Inside,
    Beyond,
}

fn owned(interval: Interval) -> KeyRange {
    KeyRange::new(
        Bytes::copy_from_slice(interval.begin()),
        Bytes::copy_from_slice(interval.end()),
    )
    .expect("an interval is ordered")
}

fn overlap(keys: Interval, interval: Interval) -> Option<KeyRange> {
    let begin = keys.begin().max(interval.begin());
    let end = keys.end().min(interval.end());
    Interval::new(begin, end)
        .ok()
        .filter(|_| keys.begin() < interval.end())
        .map(owned)
}
