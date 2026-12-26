use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{change::Change, file::depot::Configuration, replica::grouping::Origin};

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Knobs {
    pub lock_bytes: i64,
    pub batch_bytes: i64,
    pub most_read_bytes: i64,
    pub least_read_bytes: i64,
    pub versions_per_block: i64,
    pub versions_per_hash: i64,
    pub decay: f64,
    pub growth: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reign {
    Provisional,
    Settled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Known,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Commit {
    pub changes: Vec<Change>,
    pub sealed: Vec<Option<Change>>,
    pub conflicts: Vec<KeyRange>,
    pub snapshot: Version,
}

pub trait Station: Origin {
    type Draft: 'static;

    fn knobs(&self) -> &Knobs;
    fn reign(&self) -> Reign;
    fn database(&self) -> Self::Database;
    fn committed(&self) -> Version;
    fn tenant(&self, id: i64) -> Standing;
    fn configuration(&self) -> Operation<Configuration>;
    fn domain(&self, sealed: &Change) -> Result<i64, Fault>;
    fn unseal(&self, sealed: &Change) -> Operation<Change>;
    fn draft(&self) -> Self::Draft;
    fn commit(&self, draft: Self::Draft, commit: &Commit) -> Operation<()>;
}
