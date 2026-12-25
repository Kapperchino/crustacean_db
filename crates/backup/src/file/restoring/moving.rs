use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_runtime::fault::Fault;

use crate::file::shards::LAST;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Moving {
    pub removed: Bytes,
    pub added: Bytes,
}

impl Moving {
    pub fn moved(&self, key: &Bytes) -> Result<Bytes, Fault> {
        key.strip_prefix(self.removed.as_ref())
            .map(|rest| [self.added.as_ref(), rest].concat().into())
            .ok_or_else(|| Fault::violated("a restored key has the removed prefix"))
    }

    pub fn moved_end(&self, end: &Bytes) -> Result<Bytes, Fault> {
        match *end == Self::end_of(&self.removed) {
            true => Ok(Self::end_of(&self.added)),
            false => self.moved(end),
        }
    }

    pub fn end_of(prefix: &Bytes) -> Bytes {
        match prefix.is_empty() {
            true => Bytes::from_static(LAST),
            false => KeyRange::starting_with(prefix.clone()).end().clone(),
        }
    }
}
