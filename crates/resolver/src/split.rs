use bytes::Bytes;
use crustacean_core::key::KeyRange;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Edge {
    Front,
    Back,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitRequest {
    pub range: KeyRange,
    pub amount: i64,
    pub edge: Edge,
}

impl SplitRequest {
    pub fn taken(&self, key: &Bytes) -> KeyRange {
        match self.edge {
            Edge::Front => self.range.until(key),
            Edge::Back => self.range.since(key),
        }
    }

    pub fn far_end(&self) -> &Bytes {
        match self.edge {
            Edge::Front => self.range.end(),
            Edge::Back => self.range.begin(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Split {
    pub key: Bytes,
    pub used: i64,
}
