use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use bytes::Bytes;
use crustacean_core::{tag::Tag, version::Version};

use crate::{
    blocks::{BlockRules, Blocks},
    packet::Packet,
    table::{Cursor, Table},
    tag_log::{Group, TagLog},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Sizes {
    pub data: i64,
    pub state: i64,
}

impl Sizes {
    pub fn total(&self) -> i64 {
        self.data + self.state
    }

    pub fn grow(&mut self, tag: Tag, bytes: i64) {
        match tag.carries_transaction_state() {
            true => self.state += bytes,
            false => self.data += bytes,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Portion {
    pub until: Version,
    pub bytes: i64,
}

pub struct Messages {
    tags: RefCell<Table>,
    blocks: RefCell<Blocks>,
    sizes: RefCell<BTreeMap<Version, Sizes>>,
}

impl Messages {
    pub fn new(rules: BlockRules) -> Self {
        Self {
            tags: RefCell::default(),
            blocks: RefCell::new(Blocks::new(rules)),
            sizes: RefCell::default(),
        }
    }

    pub fn tag(&self, tag: Tag) -> Option<Rc<TagLog>> {
        self.tags.borrow().get(tag)
    }

    pub fn insert(&self, log: TagLog) -> Rc<TagLog> {
        self.tags.borrow_mut().insert(log)
    }

    pub fn tags(&self) -> Vec<Rc<TagLog>> {
        self.tags.borrow().iter().cloned().collect()
    }

    pub fn next_tag(&self, cursor: &mut Cursor) -> Option<Rc<TagLog>> {
        self.tags.borrow().advance(cursor)
    }

    pub fn hold(&self, version: Version, packet: &Packet) -> i64 {
        self.blocks.borrow_mut().push(version, packet)
    }

    pub fn let_go(&self, limit: Version) -> Option<i64> {
        self.blocks.borrow_mut().pop(limit)
    }

    pub fn frames(&self, log: &TagLog, group: &Group) -> Vec<Bytes> {
        let blocks = self.blocks.borrow();
        let packet = blocks
            .packet(group.version)
            .expect("indexed messages are held");
        log.frames(group, packet)
    }

    pub fn set_sizes(&self, version: Version, sizes: Sizes) {
        self.sizes.borrow_mut().insert(version, sizes);
    }

    pub fn shrink(&self, tag: Tag, group: &Group) {
        self.sizes
            .borrow_mut()
            .entry(group.version)
            .or_default()
            .grow(tag, -group.payload_bytes);
    }

    pub fn forget_sizes_before(&self, version: Version) {
        let mut sizes = self.sizes.borrow_mut();
        *sizes = sizes.split_off(&version);
    }

    pub fn has_sizes(&self) -> bool {
        !self.sizes.borrow().is_empty()
    }

    pub fn oldest_portion(
        &self,
        start: Portion,
        latest: Version,
        wanted: impl Fn(i64, &Sizes) -> bool,
    ) -> Portion {
        let sizes = self.sizes.borrow();
        let ends = sizes.keys().skip(1).copied().chain([latest]);
        sizes
            .values()
            .zip(ends)
            .scan(start, |portion, (sizes, until)| {
                wanted(portion.bytes, sizes).then(|| {
                    *portion = Portion {
                        until,
                        bytes: portion.bytes + sizes.total(),
                    };
                    *portion
                })
            })
            .last()
            .unwrap_or(start)
    }
}
