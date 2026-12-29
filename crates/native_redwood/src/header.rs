use bytes::Bytes;
use crustacean_redwood_pager::{
    binding::{Reach, Shape},
    ids::{PageId, QueueId},
    leaf::Position,
    queue::{Counts, QueueState},
};
use crustacean_redwood_tree::{foundation::FORMAT, link::Link, pager::Root};
use crustacean_runtime::fault::Fault;
use crustacean_wire::{
    domain::Flag,
    packet::{decode, encode},
    table,
};

table!(StoredQueue = 16482812 => {
    id: u32,
    head: u32,
    offset: u16,
    tail: u32,
    pages: u32,
    records: i64,
    uses_extents: Flag,
    extent_end: u32,
    is_extent_new: Flag,
});

table!(StoredMode => { mode: u32 });

table!(TreeHeader = 10847329 => {
    format: u32,
    encoding: u8,
    height: u8,
    backlog: StoredQueue,
    root: Vec<u32>,
    mode: StoredMode,
});

impl From<QueueState> for StoredQueue {
    fn from(state: QueueState) -> Self {
        let (extent_end, is_extent_new) = match state.reach {
            Reach::Fresh => (PageId::NONE, Flag::On),
            Reach::Within(last) => (last, Flag::Off),
        };
        Self {
            id: state.id.0,
            head: state.head.page.0,
            offset: state.head.offset as u16,
            tail: state.tail.0,
            pages: state.counts.pages as u32,
            records: state.counts.records,
            uses_extents: match state.shape {
                Shape::Scattered => Flag::Off,
                Shape::Extents => Flag::On,
            },
            extent_end: extent_end.0,
            is_extent_new,
        }
    }
}

impl From<&StoredQueue> for QueueState {
    fn from(stored: &StoredQueue) -> Self {
        Self {
            id: QueueId(stored.id),
            shape: match stored.uses_extents {
                Flag::Off => Shape::Scattered,
                Flag::On => Shape::Extents,
            },
            head: Position {
                page: PageId(stored.head),
                offset: usize::from(stored.offset),
            },
            tail: PageId(stored.tail),
            counts: Counts {
                pages: i64::from(stored.pages),
                records: stored.records,
            },
            reach: match stored.is_extent_new {
                Flag::On => Reach::Fresh,
                Flag::Off => Reach::Within(PageId(stored.extent_end)),
            },
        }
    }
}

impl TreeHeader {
    pub fn describing(root: &Root, backlog: QueueState, encoding: u8, mode: u32) -> Self {
        Self {
            format: FORMAT,
            encoding,
            height: root.height,
            backlog: backlog.into(),
            root: root.link.ids().iter().map(|id| id.0).collect(),
            mode: StoredMode { mode },
        }
    }

    pub fn parse(record: Bytes) -> Result<Self, Fault> {
        decode(record).map_err(|_| Fault::violated("a tree's header can be read"))
    }

    pub fn encoded(&self) -> Bytes {
        encode(self).finish()
    }

    pub fn link(&self) -> Option<Link> {
        let ids = self.root.iter();
        Link::new(
            ids.map(|id| crustacean_redwood_tree::link::PageId(*id))
                .collect(),
        )
    }
}
