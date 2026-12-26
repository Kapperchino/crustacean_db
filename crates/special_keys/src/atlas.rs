use bytes::Bytes;
use crustacean_backup::database::Row;
use crustacean_core::key::KeyRange;
use crustacean_runtime::host::Operation;

use crate::limits::Limits;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Local,
    Remote,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tenancy {
    Refused,
    Supported,
}

pub trait Module: Clone {
    fn range(&self) -> KeyRange;
    fn source(&self) -> Source;
    fn tenancy(&self) -> Tenancy;
    fn read(&self, range: &KeyRange, limits: Limits) -> Operation<Vec<Row>>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Region<M> {
    pub range: KeyRange,
    pub module: Option<M>,
}

#[derive(Clone, Debug)]
pub struct Atlas<M>(Vec<Region<M>>);

impl<M: Module> Atlas<M> {
    pub fn new(regions: Vec<Region<M>>) -> Self {
        Self(regions)
    }

    pub fn containing(&self, key: &Bytes) -> usize {
        self.0
            .partition_point(|region| region.range.begin() <= key)
            .saturating_sub(1)
    }

    pub fn containing_before(&self, key: &Bytes) -> usize {
        self.0
            .partition_point(|region| region.range.begin() < key)
            .saturating_sub(1)
    }

    pub fn at(&self, index: usize) -> Option<&Region<M>> {
        self.0.get(index)
    }

    fn module(&self, index: usize) -> Option<M> {
        self.at(index)?.module.clone()
    }

    pub fn module_at(&self, key: &Bytes) -> Option<M> {
        self.module(self.containing(key))
    }

    pub fn module_before(&self, key: &Bytes) -> Option<M> {
        self.module(self.containing_before(key))
    }

    pub fn modules_within(
        &self,
        range: &KeyRange,
    ) -> impl DoubleEndedIterator<Item = (&KeyRange, &M)> {
        let first = self.containing(range.begin());
        let last = self
            .0
            .partition_point(|region| region.range.begin() < range.end())
            .max(first);
        self.0[first..last]
            .iter()
            .filter_map(|region| region.module.as_ref().map(|module| (&region.range, module)))
    }
}
