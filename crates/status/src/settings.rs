use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_runtime::coded;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Redundancy {
    pub team: i32,
    pub usable_regions: i32,
}

coded!(Redundancy {
    team,
    usable_regions
});

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Replicas {
    Unrecorded,
    Recorded(i32),
}

impl From<Option<i32>> for Replicas {
    fn from(copies: Option<i32>) -> Self {
        copies.map_or(Self::Unrecorded, Self::Recorded)
    }
}

impl Redundancy {
    fn is_short_of(&self, replicas: &Replicas) -> bool {
        match replicas {
            Replicas::Unrecorded => true,
            Replicas::Recorded(copies) => *copies < self.team,
        }
    }

    pub fn is_met_by(&self, regions: &[Replicas]) -> bool {
        let short = regions
            .iter()
            .filter(|replicas| self.is_short_of(replicas))
            .count();
        short == 0 || (self.usable_regions == 1 && short < regions.len())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Clock {
    pub version: i64,
    pub per_second: i64,
}

coded!(Clock {
    version,
    per_second
});

impl Clock {
    pub fn seconds_left(&self, until: i64) -> Option<i64> {
        (until > self.version).then(|| (until - self.version) / self.per_second)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Destination {
    pub first: u64,
    pub second: u64,
}

coded!(Destination { first, second });

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct LogRange {
    pub begin: Bytes,
    pub end: Bytes,
    pub destination: Destination,
}

coded!(LogRange {
    begin,
    end,
    destination
});

pub fn separate_stream(logged: &[LogRange], shared: &[LogRange]) -> Option<usize> {
    let logged: BTreeSet<_> = logged.iter().collect();
    let mut seen = BTreeSet::new();
    shared
        .iter()
        .enumerate()
        .filter(|(_, range)| logged.contains(range))
        .find(|(_, range)| !seen.insert((&range.begin, &range.end)))
        .map(|(index, _)| index)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_usable_region_forgives_the_others() {
        let regions = [Replicas::Recorded(3), Replicas::Unrecorded];
        let redundancy = |usable_regions| Redundancy {
            team: 3,
            usable_regions,
        };
        assert!(redundancy(1).is_met_by(&regions));
        assert!(!redundancy(2).is_met_by(&regions));
        assert!(!redundancy(1).is_met_by(&[Replicas::Recorded(2)]));
        assert!(redundancy(2).is_met_by(&[]));
    }

    #[test]
    fn an_exemption_counts_whole_seconds() {
        let clock = Clock {
            version: 100,
            per_second: 10,
        };
        assert_eq!(clock.seconds_left(129), Some(2));
        assert_eq!(clock.seconds_left(100), None);
    }

    #[test]
    fn two_destinations_for_one_range_are_separate_streams() {
        let range = |begin: &'static [u8], destination| LogRange {
            begin: Bytes::from_static(begin),
            end: Bytes::from_static(b"z"),
            destination: Destination {
                first: destination,
                second: 0,
            },
        };
        let logged = [range(b"a", 1), range(b"a", 2), range(b"b", 1)];
        let shared = [
            range(b"a", 1),
            range(b"b", 9),
            range(b"b", 1),
            range(b"a", 2),
        ];
        assert_eq!(separate_stream(&logged, &shared), Some(3));
        assert_eq!(separate_stream(&logged[1..], &shared), None);
    }
}
