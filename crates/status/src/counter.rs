use std::iter::Sum;

use crate::{
    json::Object,
    scan::{Scanned, decimal, integer},
};

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Counter {
    pub rate: f64,
    pub roughness: f64,
    pub total: i64,
}

impl From<&[u8]> for Counter {
    fn from(text: &[u8]) -> Self {
        let rate = decimal(text);
        let roughness = rate.and_then(|Scanned { rest, .. }| decimal(rest));
        let total = roughness.and_then(|Scanned { rest, .. }| integer(rest));
        Self {
            rate: rate.map_or(0.0, |scanned| scanned.value),
            roughness: roughness.map_or(0.0, |scanned| scanned.value),
            total: total.map_or(0, |scanned| scanned.value),
        }
    }
}

impl Counter {
    fn joined(self, other: Self) -> Self {
        let rate = self.rate + other.rate;
        Self {
            rate,
            roughness: match rate {
                0.0 => 0.0,
                _ => {
                    self.roughness
                        .mul_add(self.rate, other.roughness * other.rate)
                        / rate
                }
            },
            total: self.total.wrapping_add(other.total),
        }
    }

    pub fn to_object(self) -> Object {
        Object::default()
            .with("hz", self.rate)
            .with("roughness", self.roughness)
            .with("counter", self.total)
    }
}

impl Sum for Counter {
    fn sum<I: Iterator<Item = Self>>(counters: I) -> Self {
        counters.fold(Self::default(), Self::joined)
    }
}
