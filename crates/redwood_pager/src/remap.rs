use std::collections::{BTreeMap, HashMap};

use crate::{
    ids::{PageId, Version},
    record::{Fate, Remap},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Change {
    pub version: Version,
    pub fate: Fate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Leftover {
    Freed,
    FreedUnlessDetached,
    Kept,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Superseded,
    Forgotten,
    Discarded(PageId),
    Restored { from: PageId, leftover: Leftover },
    Retired,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Successor {
    Absent,
    Readable(Fate),
    Expired(Fate),
}

impl Successor {
    fn verdict(self, from: PageId) -> Verdict {
        match self {
            Self::Absent => Verdict::Restored {
                from,
                leftover: Leftover::FreedUnlessDetached,
            },
            Self::Readable(Fate::Detached) => Verdict::Restored {
                from,
                leftover: Leftover::Kept,
            },
            Self::Readable(_) => Verdict::Restored {
                from,
                leftover: Leftover::Freed,
            },
            Self::Expired(Fate::Detached) => Verdict::Forgotten,
            Self::Expired(_) => Verdict::Discarded(from),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Standing {
    Current(Successor),
    Freed,
    Contradicted,
}

#[derive(Debug, Default)]
pub struct Remapped {
    pages: HashMap<PageId, BTreeMap<Version, Fate>>,
}

impl Remapped {
    pub fn len(&self) -> usize {
        self.pages.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    pub fn record(&mut self, remap: Remap) {
        self.pages
            .entry(remap.original)
            .or_default()
            .insert(remap.version, remap.fate);
    }

    pub fn latest(&self, page: PageId) -> Option<Change> {
        let changes = self.pages.get(&page)?;
        changes.last_key_value().map(|(version, fate)| Change {
            version: *version,
            fate: *fate,
        })
    }

    pub fn physical(&self, page: PageId, version: Version) -> Option<PageId> {
        let physical = self
            .pages
            .get(&page)
            .and_then(|changes| changes.range(..=version).next_back())
            .map_or(page, |(_, fate)| fate.page());
        physical.exists().then_some(physical)
    }

    pub fn judge(&self, remap: &Remap, retained: Version) -> Option<Verdict> {
        let changes = self.pages.get(&remap.original)?;
        let current = *changes.get(&remap.version)?;
        let successor = changes.range(remap.version.next()..).next().map_or(
            Successor::Absent,
            |(version, fate)| match *version > retained {
                true => Successor::Readable(*fate),
                false => Successor::Expired(*fate),
            },
        );
        let standing = match (current == remap.fate, current) {
            (true, _) => Standing::Current(successor),
            (false, Fate::Freed) => Standing::Freed,
            (false, Fate::Moved(_) | Fate::Detached) => Standing::Contradicted,
        };
        match (remap.fate, standing) {
            (Fate::Freed | Fate::Detached, Standing::Current(Successor::Absent)) => {
                Some(Verdict::Retired)
            }
            (Fate::Freed | Fate::Detached, _) | (_, Standing::Contradicted) => None,
            (Fate::Moved(_), Standing::Freed) => Some(Verdict::Superseded),
            (Fate::Moved(from), Standing::Current(successor)) => Some(successor.verdict(from)),
        }
    }

    pub fn forget(&mut self, remap: &Remap) -> Option<Fate> {
        let changes = self.pages.get_mut(&remap.original)?;
        changes.remove(&remap.version);
        let next = changes.range(remap.version..).next().map(|(_, fate)| *fate);
        if changes.is_empty() {
            self.pages.remove(&remap.original);
        }
        next
    }
}
