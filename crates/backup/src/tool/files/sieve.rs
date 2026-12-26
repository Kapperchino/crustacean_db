use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;

use crate::{
    change::{Change, Kind},
    file::restoring::filter::Filter,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Caution {
    Quick,
    Doubled,
}

pub struct Sieve {
    prefixes: Vec<Bytes>,
    ranges: Vec<KeyRange>,
    filter: Filter,
    caution: Caution,
}

fn agreed(is_agreed: bool, expectation: &str, answer: bool) -> Result<bool, Fault> {
    is_agreed
        .then_some(answer)
        .ok_or_else(|| Fault::violated(expectation))
}

impl Sieve {
    pub fn new(prefixes: &[Bytes], caution: Caution) -> Result<Self, Fault> {
        let is_bounded = |prefix: &Bytes| prefix.iter().any(|byte| *byte != 0xff);
        match prefixes.iter().all(is_bounded) {
            true => {
                let ranges = prefixes.iter().cloned().map(KeyRange::starting_with);
                let ranges: Vec<KeyRange> = ranges.collect();
                Ok(Self {
                    prefixes: prefixes.to_vec(),
                    filter: Filter::from(ranges.as_slice()),
                    ranges,
                    caution,
                })
            }
            false => Err(Fault::violated("a key prefix has a successor")),
        }
    }

    fn is_open(&self) -> bool {
        self.prefixes.is_empty()
    }

    pub fn admits_file(&self, keys: &KeyRange) -> Result<bool, Fault> {
        let is_admitted = self.filter.admits(keys);
        let is_met = || self.ranges.iter().any(|range| range.intersects(keys));
        match self.caution {
            Caution::Quick => Ok(is_admitted),
            Caution::Doubled if is_met() => {
                agreed(is_admitted, "the filter admits a matching file", true)
            }
            Caution::Doubled => Ok(false),
        }
    }

    pub fn admits_key(&self, key: &Bytes) -> Result<bool, Fault> {
        let is_admitted = || self.filter.admits(&KeyRange::single(key.clone()));
        let is_met = || self.has_prefix_of(key);
        match (self.is_open(), self.caution) {
            (true, _) => Ok(true),
            (false, Caution::Doubled) if is_met() => {
                agreed(is_admitted(), "the filter admits a matching key", true)
            }
            (false, _) => Ok(is_admitted()),
        }
    }

    pub fn admits_change(&self, change: &Change) -> Result<bool, Fault> {
        match self.is_open() {
            true => Ok(true),
            false => self.sift(change),
        }
    }

    fn sift(&self, change: &Change) -> Result<bool, Fault> {
        let (keys, is_met) = match change.kind {
            Kind::CLEAR_RANGE => {
                let keys = KeyRange::new(change.first.clone(), change.second.clone());
                let keys = keys.map_err(Fault::genuine)?;
                let is_met = self.ranges.iter().any(|range| range.intersects(&keys));
                (keys, is_met)
            }
            kind if kind.is_single_key() => (
                KeyRange::single(change.first.clone()),
                self.has_prefix_of(&change.first),
            ),
            _ => Err(Fault::violated("a filtered mutation touches keys"))?,
        };
        let is_admitted = self.filter.admits(&keys);
        match self.caution {
            Caution::Quick => Ok(is_admitted),
            Caution::Doubled => agreed(
                is_admitted == is_met,
                "both ways of filtering agree",
                is_admitted,
            ),
        }
    }

    fn has_prefix_of(&self, key: &Bytes) -> bool {
        self.prefixes.iter().any(|prefix| key.starts_with(prefix))
    }
}
