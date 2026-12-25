use crustacean_core::{tag::Tag, version::Version};

use crate::{keys::WorkerStatus, progress::Epoch, uid::Uid};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Era {
    Current,
    Past { last: Version },
}

impl Era {
    pub fn last(self) -> Option<Version> {
        match self {
            Self::Current => None,
            Self::Past { last } => Some(last),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Assignment {
    pub id: Uid,
    pub tag: Tag,
    pub total_tags: i32,
    pub start: Version,
    pub era: Era,
    pub recruited: Epoch,
    pub epoch: Epoch,
}

impl Assignment {
    pub fn status(&self, version: Version) -> WorkerStatus {
        WorkerStatus {
            epoch: self.epoch,
            version,
            tag: self.tag,
            total_tags: self.total_tags,
        }
    }

    pub fn is_for_recruited_epoch(&self) -> bool {
        self.epoch == self.recruited
    }

    pub fn leads(&self) -> bool {
        self.is_for_recruited_epoch() && self.tag.id == 0
    }
}
