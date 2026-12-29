use std::ops::Range;

use crustacean_core::version::Version;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Occupancy {
    Active,
    Idle,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cached {
    pub version: Version,
    pub latest: Version,
    pub popped: Version,
    pub occupancy: Occupancy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Opening {
    Popped,
    ReadDisk,
    Skip,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Recording {
    Create,
    Continue,
    Restart,
    Decline,
}

pub fn opening(cached: Option<Cached>, begin: Version) -> Opening {
    match cached {
        Some(cached) if begin < cached.popped => Opening::Popped,
        Some(cached) if cached.version <= begin => Opening::ReadDisk,
        _ => Opening::Skip,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reading {
    pub original_begin: Version,
    pub begin: Version,
    pub end: Version,
}

impl Reading {
    pub fn recording(&self, cached: Option<Cached>) -> Recording {
        match cached {
            _ if self.end != Version::LAST => Recording::Decline,
            None => Recording::Create,
            Some(Cached {
                occupancy: Occupancy::Idle,
                version,
                latest,
                ..
            }) if version <= self.begin => match self.original_begin.0 > latest.0 + 1 {
                true => Recording::Restart,
                false => Recording::Continue,
            },
            Some(_) => Recording::Decline,
        }
    }
}

pub fn unsaved(versions: &[Version], latest: Version) -> Range<usize> {
    let saved = versions
        .iter()
        .take_while(|version| **version <= latest)
        .count();
    saved..versions.len()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Extent {
    Open(Range<usize>),
    Last(Range<usize>),
}

pub fn wanted(versions: &[Version], begin: Version, end: Version) -> Extent {
    let first = versions
        .iter()
        .take_while(|version| **version < begin)
        .count();
    let beyond = versions[first..]
        .iter()
        .rev()
        .take_while(|version| **version >= end)
        .count();
    let kept = first..versions.len() - beyond;
    match beyond {
        0 => Extent::Open(kept),
        _ => Extent::Last(kept),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CACHED: Cached = Cached {
        version: Version(10),
        latest: Version(50),
        popped: Version(5),
        occupancy: Occupancy::Idle,
    };

    fn versions(versions: &[i64]) -> Vec<Version> {
        versions.iter().copied().map(Version).collect()
    }

    #[test]
    fn a_reader_starts_from_disk_when_the_cache_reaches_back() {
        assert_eq!(opening(Some(CACHED), Version(4)), Opening::Popped);
        assert_eq!(opening(Some(CACHED), Version(9)), Opening::Skip);
        assert_eq!(opening(Some(CACHED), Version(10)), Opening::ReadDisk);
        assert_eq!(opening(None, Version(10)), Opening::Skip);
    }

    #[test]
    fn only_an_endless_reader_records() {
        let reading = Reading {
            original_begin: Version(20),
            begin: Version(51),
            end: Version::LAST,
        };
        assert_eq!(reading.recording(None), Recording::Create);
        assert_eq!(reading.recording(Some(CACHED)), Recording::Continue);
        let late = Reading {
            original_begin: Version(52),
            ..reading
        };
        assert_eq!(late.recording(Some(CACHED)), Recording::Restart);
        let active = Cached {
            occupancy: Occupancy::Active,
            ..CACHED
        };
        assert_eq!(reading.recording(Some(active)), Recording::Decline);
        let finite = Reading {
            end: Version(60),
            ..reading
        };
        assert_eq!(finite.recording(None), Recording::Decline);
    }

    #[test]
    fn batches_outside_the_range_are_dropped() {
        let batches = versions(&[1, 3, 5, 7]);
        assert_eq!(unsaved(&batches, Version(3)), 2..4);
        assert_eq!(wanted(&batches, Version(3), Version(7)), Extent::Last(1..3));
        assert_eq!(wanted(&batches, Version(3), Version(8)), Extent::Open(1..4));
        assert_eq!(wanted(&batches, Version(9), Version(9)), Extent::Open(4..4));
    }
}
