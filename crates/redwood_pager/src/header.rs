use bytes::Bytes;
use crustacean_runtime::fault::Fault;

use crate::{
    binding::{Reach, Shape},
    document::{Block, Draft, Form, Plan, Table},
    ids::{PageId, QueueId, Version},
    leaf::Position,
    queue::{Counts, QueueState},
};

pub const FORMAT: u16 = 10;
pub const HEADER_BLOCK: usize = 4096;
pub const RESERVED_PAGES: i64 = 2;

pub const IDENTIFIER: u32 = 11_836_690;
const FILLER: u8 = 0xff;
const FIRST_QUEUE: usize = 8;
const HEADER: Form = Form {
    slots: &[30, 66, 64, 28, 32, 4, 36, 12, 20, 40, 44, 48, 52, 56, 60],
    alignment: 8,
};
const QUEUE: Form = Form {
    slots: &[22, 36, 12, 16, 32, 20, 24, 4, 34, 28, 35],
    alignment: 8,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueStates {
    pub free: QueueState,
    pub free_extents: QueueState,
    pub used_extents: QueueState,
    pub delayed: QueueState,
    pub remaps: QueueState,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitHeader {
    pub format: u16,
    pub queue_count: u32,
    pub page_size: u32,
    pub page_count: i64,
    pub extent_size: u32,
    pub committed: Version,
    pub oldest: Version,
    pub record: Bytes,
    pub queues: QueueStates,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Edition {
    Current(Box<CommitHeader>),
    Foreign(u16),
    Unidentified(u32),
}

impl CommitHeader {
    pub fn encode(&self, room: &mut [u8]) {
        let queues = [
            &self.queues.free,
            &self.queues.free_extents,
            &self.queues.used_extents,
            &self.queues.delayed,
            &self.queues.remaps,
        ];
        let mut plan = Plan::default();
        let record = plan.text(self.record.len());
        let blocks = queues.map(|_| plan.table(&QUEUE));
        let main = plan.table(&HEADER);
        let mut draft = plan.draft(room, IDENTIFIER, main, [&HEADER, &QUEUE]);
        draft.open(main, &HEADER);
        draft.number(main, &HEADER, 0, self.format.to_le_bytes());
        draft.number(main, &HEADER, 1, self.queue_count.to_le_bytes());
        draft.number(main, &HEADER, 2, self.page_size.to_le_bytes());
        draft.number(main, &HEADER, 3, self.page_count.to_le_bytes());
        draft.number(main, &HEADER, 4, self.extent_size.to_le_bytes());
        draft.number(main, &HEADER, 5, self.committed.0.to_le_bytes());
        draft.number(main, &HEADER, 6, self.oldest.0.to_le_bytes());
        draft.point(main, &HEADER, 7, record);
        draft.text(record, &self.record);
        queues
            .into_iter()
            .zip(blocks)
            .enumerate()
            .for_each(|(place, (queue, block))| {
                draft.point(main, &HEADER, FIRST_QUEUE + place, block);
                write_queue(&mut draft, block, queue);
            });
        let length = draft.length();
        room[length..].fill(FILLER);
    }

    pub fn decode(bytes: &[u8]) -> Result<Edition, Fault> {
        match Table::identifier(bytes)? {
            IDENTIFIER => Self::decode_edition(&Table::root(bytes)?),
            other => Ok(Edition::Unidentified(other)),
        }
    }

    fn decode_edition(table: &Table) -> Result<Edition, Fault> {
        match u16::from_le_bytes(table.number(0)?) {
            FORMAT => Self::read(table).map(|header| Edition::Current(Box::new(header))),
            foreign => Ok(Edition::Foreign(foreign)),
        }
    }

    fn read(table: &Table) -> Result<Self, Fault> {
        let queue = |place| {
            let queue = table.table(FIRST_QUEUE + place)?;
            read_queue(&queue.ok_or_else(|| Fault::violated("a header describes its queues"))?)
        };
        Ok(Self {
            format: FORMAT,
            queue_count: u32::from_le_bytes(table.number(1)?),
            page_size: u32::from_le_bytes(table.number(2)?),
            page_count: i64::from_le_bytes(table.number(3)?),
            extent_size: u32::from_le_bytes(table.number(4)?),
            committed: Version(i64::from_le_bytes(table.number(5)?)),
            oldest: Version(i64::from_le_bytes(table.number(6)?)),
            record: Bytes::copy_from_slice(table.text(7)?),
            queues: QueueStates {
                free: queue(0)?,
                free_extents: queue(1)?,
                used_extents: queue(2)?,
                delayed: queue(3)?,
                remaps: queue(4)?,
            },
        })
    }
}

fn write_queue(draft: &mut Draft, block: Block, state: &QueueState) {
    let shape = match state.shape {
        Shape::Scattered => 0_u8,
        Shape::Extents => 1,
    };
    let (extent_end, fresh_extent) = match state.reach {
        Reach::Fresh => (PageId::NONE, 1_u8),
        Reach::Within(last) => (last, 0),
    };
    draft.open(block, &QUEUE);
    draft.number(block, &QUEUE, 0, state.id.0.to_le_bytes());
    draft.number(block, &QUEUE, 1, state.head.page.0.to_le_bytes());
    let offset = state.head.offset as u16;
    draft.number(block, &QUEUE, 2, offset.to_le_bytes());
    draft.number(block, &QUEUE, 3, state.tail.0.to_le_bytes());
    let pages = state.counts.pages as u32;
    draft.number(block, &QUEUE, 4, pages.to_le_bytes());
    draft.number(block, &QUEUE, 5, state.counts.records.to_le_bytes());
    draft.number(block, &QUEUE, 6, [shape]);
    draft.number(block, &QUEUE, 7, extent_end.0.to_le_bytes());
    draft.number(block, &QUEUE, 8, [fresh_extent]);
}

fn read_queue(table: &Table) -> Result<QueueState, Fault> {
    Ok(QueueState {
        id: QueueId(u32::from_le_bytes(table.number(0)?)),
        shape: match table.number(6)? {
            [0] => Shape::Scattered,
            [_] => Shape::Extents,
        },
        head: Position {
            page: PageId(u32::from_le_bytes(table.number(1)?)),
            offset: usize::from(u16::from_le_bytes(table.number(2)?)),
        },
        tail: PageId(u32::from_le_bytes(table.number(3)?)),
        counts: Counts {
            pages: i64::from(u32::from_le_bytes(table.number(4)?)),
            records: i64::from_le_bytes(table.number(5)?),
        },
        reach: match table.number(8)? {
            [0] => Reach::Within(PageId(u32::from_le_bytes(table.number(7)?))),
            [_] => Reach::Fresh,
        },
    })
}
