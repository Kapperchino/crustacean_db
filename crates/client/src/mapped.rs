use bytes::Bytes;
use crustacean_core::protocol::{Continuation, Row};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MappedRow {
    pub row: Row,
    pub begin: Bytes,
    pub end: Bytes,
    pub found: Vec<Row>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MappedPage {
    pub rows: Vec<MappedRow>,
    pub continuation: Continuation,
}

impl Default for MappedPage {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            continuation: Continuation::Exhausted,
        }
    }
}
