use std::cmp::Ordering;

use bytes::Bytes;

#[derive(Clone, Debug, Default)]
pub struct Edge {
    base: Bytes,
    zeros: usize,
}

impl Edge {
    pub fn after(base: Bytes) -> Self {
        Self { base, zeros: 1 }
    }

    pub fn next(&self) -> Self {
        Self {
            base: self.base.clone(),
            zeros: self.zeros + 1,
        }
    }

    pub fn len(&self) -> usize {
        self.base.len() + self.zeros
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn key(&self) -> Bytes {
        match self.zeros {
            0 => self.base.clone(),
            zeros => self
                .base
                .iter()
                .copied()
                .chain(std::iter::repeat_n(0, zeros))
                .collect(),
        }
    }

    pub fn follows(&self, earlier: &Self) -> bool {
        self.len() == earlier.len() + 1 && *self == earlier.next()
    }
}

impl From<Bytes> for Edge {
    fn from(base: Bytes) -> Self {
        Self { base, zeros: 0 }
    }
}

impl From<&Bytes> for Edge {
    fn from(base: &Bytes) -> Self {
        base.clone().into()
    }
}

impl Ord for Edge {
    fn cmp(&self, other: &Self) -> Ordering {
        let shared = self.base.len().min(other.base.len());
        let (left, left_rest) = self.base.split_at(shared);
        let (right, right_rest) = other.base.split_at(shared);
        let is_heavy = |rest: &[u8]| rest.iter().any(|byte| *byte != 0);
        left.cmp(right)
            .then_with(|| is_heavy(left_rest).cmp(&is_heavy(right_rest)))
            .then_with(|| self.len().cmp(&other.len()))
    }
}

impl PartialOrd for Edge {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Edge {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Edge {}

impl PartialEq<Bytes> for Edge {
    fn eq(&self, other: &Bytes) -> bool {
        self.cmp(&other.into()).is_eq()
    }
}

impl PartialOrd<Bytes> for Edge {
    fn partial_cmp(&self, other: &Bytes) -> Option<Ordering> {
        Some(self.cmp(&Self::from(other)))
    }
}
