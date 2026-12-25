use std::ops::Range;

use crate::{
    envelope::payload_range,
    ids::PageId,
    page::Page,
    record::{Codec, Decoded},
};

const NEXT_PAGE_AT: usize = 0;
const NEXT_OFFSET_AT: usize = 4;
const END_AT: usize = 6;
const EXTENT_PLACE_AT: usize = 8;
const EXTENT_END_AT: usize = 12;
const ROOM_AT: usize = 16;

pub const LINK_BYTES: usize = 18;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Position {
    pub page: PageId,
    pub offset: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExtentPlace {
    pub current: PageId,
    pub last: PageId,
}

impl ExtentPlace {
    pub const NOWHERE: Self = Self {
        current: PageId::NONE,
        last: PageId::NONE,
    };

    pub fn following(self) -> Option<PageId> {
        (self.current < self.last).then(|| self.current.plus(1))
    }

    pub fn is_last(self) -> bool {
        self.current == self.last
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Link {
    pub next: Position,
    pub end: usize,
    pub place: ExtentPlace,
    pub room: usize,
}

impl Link {
    pub fn within(&self, offset: usize) -> Option<usize> {
        (offset <= self.end).then_some(offset)
    }

    pub fn read(payload: &[u8]) -> Self {
        let long = |at: usize| {
            u32::from_le_bytes([
                payload[at],
                payload[at + 1],
                payload[at + 2],
                payload[at + 3],
            ])
        };
        let short = |at: usize| usize::from(u16::from_le_bytes([payload[at], payload[at + 1]]));
        Self {
            next: Position {
                page: PageId(long(NEXT_PAGE_AT)),
                offset: short(NEXT_OFFSET_AT),
            },
            end: short(END_AT),
            place: ExtentPlace {
                current: PageId(long(EXTENT_PLACE_AT)),
                last: PageId(long(EXTENT_END_AT)),
            },
            room: short(ROOM_AT),
        }
    }

    pub fn write(&self, payload: &mut [u8]) {
        let long = |id: PageId| id.0.to_le_bytes();
        let short = |number: usize| (number as u16).to_le_bytes();
        payload[NEXT_PAGE_AT..NEXT_OFFSET_AT].copy_from_slice(&long(self.next.page));
        payload[NEXT_OFFSET_AT..END_AT].copy_from_slice(&short(self.next.offset));
        payload[END_AT..EXTENT_PLACE_AT].copy_from_slice(&short(self.end));
        payload[EXTENT_PLACE_AT..EXTENT_END_AT].copy_from_slice(&long(self.place.current));
        payload[EXTENT_END_AT..ROOM_AT].copy_from_slice(&long(self.place.last));
        payload[ROOM_AT..LINK_BYTES].copy_from_slice(&short(self.room));
    }
}

#[derive(Clone)]
pub struct Leaf<P>(pub P);

impl<P: Page> Leaf<P> {
    pub fn capacity(&self) -> usize {
        self.0.read(|bytes| payload_range(bytes).len()) - LINK_BYTES
    }

    pub fn link(&self) -> Link {
        self.0
            .read(|bytes| Link::read(&bytes[payload_range(bytes)]))
    }

    pub fn relink(&self, link: &Link) {
        self.0.write(|bytes| {
            let payload = payload_range(bytes);
            link.write(&mut bytes[payload]);
        });
    }

    pub fn put<C: Codec>(&self, codec: &C, record: &C::Record, range: Range<usize>) {
        self.0.write(|bytes| {
            let start = payload_range(bytes).start + LINK_BYTES;
            codec.encode(record, &mut bytes[start + range.start..start + range.end]);
            let end_at = start - LINK_BYTES + END_AT;
            bytes[end_at..end_at + 2].copy_from_slice(&(range.end as u16).to_le_bytes());
        });
    }

    pub fn get<C: Codec>(&self, codec: &C, offset: usize) -> Option<Decoded<C::Record>> {
        (offset < self.link().end).then_some(())?;
        self.0.read(|bytes| {
            let start = payload_range(bytes).start + LINK_BYTES;
            codec.decode(bytes.get(start + offset..)?)
        })
    }

    pub fn records<C: Codec>(&self, codec: &C, start: usize) -> Option<Vec<C::Record>> {
        let end = self.link().end;
        let mut offset = start;
        let mut records = Vec::new();
        while records.is_empty() || offset != end {
            let decoded = self.get(codec, offset)?;
            offset += decoded.size;
            records.push(decoded.record);
        }
        Some(records)
    }

    pub fn clear(&self, range: Range<usize>) {
        self.0.write(|bytes| {
            let start = payload_range(bytes).start + LINK_BYTES;
            bytes[start + range.start..start + range.end].fill(0);
        });
    }
}
