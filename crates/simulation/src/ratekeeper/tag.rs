use crustacean_ratekeeper::{
    counter::BusyTag,
    table::Key,
    tag::{Tag, TagName},
};

use crate::memory::Items;

#[repr(C)]
pub struct RawTag {
    text: Items<u8>,
    hash: u64,
}

impl RawTag {
    pub unsafe fn name(&self) -> TagName<'_> {
        TagName {
            text: unsafe { self.text.as_slice() },
            hash: self.hash,
        }
    }
}

impl From<&Tag> for RawTag {
    fn from(tag: &Tag) -> Self {
        Self {
            text: Items::from(tag.as_bytes()),
            hash: tag.digest(),
        }
    }
}

#[repr(C)]
pub struct RawBusyTag {
    tag: RawTag,
    rate: f64,
    busyness: f64,
}

impl RawBusyTag {
    pub unsafe fn to_busy_tag(&self) -> BusyTag {
        BusyTag {
            tag: unsafe { self.tag.name() }.to_tag(),
            rate: self.rate,
            busyness: self.busyness,
        }
    }
}

impl From<&BusyTag> for RawBusyTag {
    fn from(busy: &BusyTag) -> Self {
        Self {
            tag: RawTag::from(&busy.tag),
            rate: busy.rate,
            busyness: busy.busyness,
        }
    }
}
