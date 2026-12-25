use std::collections::BTreeSet;

use bytes::Bytes;
use crustacean_core::{key::KeyRange, range_map::RangeMap};
use crustacean_runtime::fault::Fault;

use crate::{
    change::{Change, Kind, METADATA_VERSION, NORMAL_END},
    config::Ranges,
};

type Destinations = BTreeSet<usize>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Piece {
    pub text: Bytes,
    pub destinations: Destinations,
}

#[derive(Default)]
pub struct Coverage(RangeMap<Destinations, ()>);

impl Coverage {
    pub fn requested(ranges: Option<&Ranges>) -> Vec<KeyRange> {
        ranges
            .map(|Ranges(ranges)| ranges.clone())
            .filter(|ranges| !ranges.is_empty())
            .unwrap_or_else(|| vec![KeyRange::until_key(Bytes::from_static(NORMAL_END))])
    }

    pub fn including(self, destination: usize, range: &KeyRange) -> Self {
        let metadata = KeyRange::single(Bytes::from_static(METADATA_VERSION));
        [range, &metadata]
            .into_iter()
            .fold(self, |covered, range| covered.extended(destination, range))
    }

    pub fn is_merged(&self) -> bool {
        let segments = || self.0.segments(&KeyRange::everything());
        segments()
            .zip(segments().skip(1))
            .all(|(segment, next)| segment.value != next.value)
    }

    fn extended(self, destination: usize, range: &KeyRange) -> Self {
        let segments: Vec<_> = self.0.segments(range).collect();
        let extended = segments.into_iter().fold(self.0, |covered, segment| {
            let mut destinations = segment.value;
            destinations.insert(destination);
            covered.assign(&segment.range, destinations)
        });
        Self(extended)
    }

    pub fn pieces(&self, change: &Change, text: &Bytes) -> Result<Vec<Piece>, Fault> {
        match change.kind {
            Kind::CLEAR_RANGE => {
                let cleared = KeyRange::new(change.first.clone(), change.second.clone())
                    .map_err(Fault::genuine)?;
                Ok(self
                    .0
                    .segments(&cleared)
                    .filter(|segment| !segment.value.is_empty())
                    .map(|segment| Piece {
                        text: Bytes::from(&Change::clearing(&segment.range)),
                        destinations: segment.value,
                    })
                    .collect())
            }
            _ => Ok(vec![Piece {
                text: text.clone(),
                destinations: self.0.at(&change.first),
            }]),
        }
    }
}
