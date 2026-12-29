use bytes::Bytes;

use crate::layout::{LEAD, Layout, Shape};

const USUAL_INLINE: usize = 256;
const USUAL_LINKS: usize = 16;
const USUAL_TABLES: usize = 12;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Position(usize);

impl Position {
    fn relative_to(self, slot: Self) -> [u8; 4] {
        (slot.0 as u32).wrapping_sub(self.0 as u32).to_le_bytes()
    }
}

struct Extent {
    size: usize,
    lead: usize,
    align: usize,
}

struct Link {
    slot: usize,
    target: Position,
}

struct Described {
    table: Position,
    layout: &'static Layout,
}

pub struct Builder {
    bytes: Vec<u8>,
    head: usize,
    inline: Vec<u8>,
    links: Vec<Link>,
    tables: Vec<Described>,
    nothing: Option<Position>,
}

impl Builder {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            bytes: vec![0; capacity],
            head: capacity,
            inline: Vec::with_capacity(USUAL_INLINE),
            links: Vec::with_capacity(USUAL_LINKS),
            tables: Vec::with_capacity(USUAL_TABLES),
            nothing: None,
        }
    }

    pub fn written(&self) -> &[u8] {
        &self.bytes[self.head..]
    }

    pub fn finish(self) -> Bytes {
        Bytes::from(self.bytes).slice(self.head..)
    }

    pub fn push(&mut self, bytes: &[u8]) -> Position {
        let position = self.reserve(Extent {
            size: bytes.len(),
            lead: 0,
            align: 1,
        });
        self.overwrite(position, bytes);
        position
    }

    fn sequence(&mut self, len: usize, write: impl FnOnce(&mut Self) -> Position) -> Position {
        match (len, self.nothing) {
            (0, Some(nothing)) => nothing,
            (0, None) => {
                let nothing = write(self);
                self.nothing = Some(nothing);
                nothing
            }
            _ => write(self),
        }
    }

    pub fn blob(&mut self, len: usize, fill: impl FnOnce(&mut [u8])) -> Position {
        self.sequence(len, |builder| builder.write_blob(len, fill))
    }

    fn write_blob(&mut self, len: usize, fill: impl FnOnce(&mut [u8])) -> Position {
        let position = self.reserve(Extent {
            size: LEAD + len,
            lead: LEAD,
            align: LEAD,
        });
        self.overwrite(position, &(len as u32).to_le_bytes());
        let begin = self.head + LEAD;
        fill(&mut self.bytes[begin..begin + len]);
        position
    }

    pub fn embed(&mut self, slot: usize, bytes: &[u8]) {
        self.inline[slot..slot + bytes.len()].copy_from_slice(bytes);
    }

    pub fn link(&mut self, slot: usize, target: Position) {
        self.links.push(Link { slot, target });
    }

    pub fn vector(
        &mut self,
        count: usize,
        shape: Shape,
        fill: impl FnMut(&mut Self, usize, usize),
    ) -> Position {
        self.sequence(count, |builder| builder.write_vector(count, shape, fill))
    }

    pub fn write_vector(
        &mut self,
        count: usize,
        shape: Shape,
        mut fill: impl FnMut(&mut Self, usize, usize),
    ) -> Position {
        let align = match count {
            0 => LEAD,
            _ => shape.align.max(LEAD),
        };
        let position = self.frame(count * shape.size, align, |builder, base| {
            (0..count).for_each(|index| fill(builder, index, base + index * shape.size));
        });
        self.overwrite(position, &(count as u32).to_le_bytes());
        position
    }

    pub fn table(
        &mut self,
        layout: &'static Layout,
        fill: impl FnOnce(&mut Slots<'_>),
    ) -> Position {
        let table = self.frame(layout.size() - LEAD, layout.align(), |builder, base| {
            fill(&mut Slots {
                builder,
                layout,
                base,
                next: 0,
            });
        });
        self.tables.push(Described { table, layout });
        table
    }

    pub fn root(&mut self, identifier: u32, target: Position) {
        self.describe_tables();
        let position = self.reserve(Extent {
            size: 2 * LEAD,
            lead: 0,
            align: 2 * LEAD,
        });
        self.overwrite(position, &target.relative_to(position));
        let second = Position(position.0 - LEAD);
        self.overwrite(second, &identifier.to_le_bytes());
    }

    fn describe_tables(&mut self) {
        let tables = std::mem::take(&mut self.tables);
        let none = Vec::with_capacity(tables.len());
        let layouts = tables.iter().rev().fold(none, |mut known, table| {
            if !known.contains(&table.layout) {
                known.push(table.layout);
            }
            known
        });
        layouts.into_iter().rev().for_each(|layout| {
            let vtable = self.push(layout.encoded());
            tables
                .iter()
                .filter(|described| described.layout == layout)
                .for_each(|described| {
                    let distance = described.table.relative_to(vtable);
                    self.overwrite(described.table, &distance);
                });
        });
    }

    fn frame(
        &mut self,
        size: usize,
        align: usize,
        fill: impl FnOnce(&mut Self, usize),
    ) -> Position {
        let (base, first_link) = (self.inline.len(), self.links.len());
        self.inline.resize(base + size, 0);
        fill(self, base);
        let position = self.reserve(Extent {
            size: LEAD + size,
            lead: LEAD,
            align,
        });
        let begin = self.head + LEAD;
        self.bytes[begin..begin + size].copy_from_slice(&self.inline[base..]);
        self.inline.truncate(base);
        self.links.drain(first_link..).for_each(|link| {
            let slot = LEAD + link.slot - base;
            let offset = link.target.relative_to(Position(position.0 - slot));
            let at = self.head + slot;
            self.bytes[at..at + offset.len()].copy_from_slice(&offset);
        });
        position
    }

    fn overwrite(&mut self, position: Position, bytes: &[u8]) {
        let begin = self.bytes.len() - position.0;
        self.bytes[begin..begin + bytes.len()].copy_from_slice(bytes);
    }

    fn reserve(&mut self, extent: Extent) -> Position {
        let end = self.bytes.len() - self.head + extent.size;
        let position = (end - extent.lead).next_multiple_of(extent.align) + extent.lead;
        self.grow_to(position);
        self.head = self.bytes.len() - position;
        Position(position)
    }

    fn grow_to(&mut self, needed: usize) {
        let len = self.bytes.len();
        if needed > len {
            let grown = needed.max(2 * len);
            let mut bytes = vec![0; grown];
            bytes[grown - (len - self.head)..].copy_from_slice(self.written());
            self.head += grown - len;
            self.bytes = bytes;
        }
    }
}

pub struct Slots<'a> {
    builder: &'a mut Builder,
    layout: &'static Layout,
    base: usize,
    next: usize,
}

impl Slots<'_> {
    pub fn take(&mut self) -> usize {
        let slot = self.base + self.layout.offset(self.next) - LEAD;
        self.next += 1;
        slot
    }

    pub fn builder(&mut self) -> &mut Builder {
        self.builder
    }
}
