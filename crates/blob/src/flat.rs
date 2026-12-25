use std::ops::Range;

const PREFIX_BYTES: usize = 8;
const HEADER_BYTES: usize = 8;
const WORD: usize = 4;
const LARGEST_TABLE: usize = 32;

pub struct Layout {
    shape: &'static [u16],
}

impl Layout {
    pub const ROOT: Self = Self::new(&[6, 8, 4]);

    pub const fn new(shape: &'static [u16]) -> Self {
        Self { shape }
    }

    fn table_bytes(&self) -> usize {
        usize::from(self.shape[1])
    }

    fn slot(&self, field: usize) -> usize {
        usize::from(self.shape[field + 2])
    }

    fn bytes(&self) -> usize {
        size_of_val(self.shape)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Position(usize);

#[derive(Clone, Copy)]
pub enum Field {
    Absent,
    Byte(u8),
    Short(u16),
    Word(i32),
    Link(Position),
}

struct Placed {
    start: usize,
    layout: usize,
}

pub struct Image {
    layouts: &'static [Layout],
    bytes: Vec<u8>,
    used: usize,
    nothing: Option<Position>,
    placed: Vec<Placed>,
}

fn aligned(offset: usize, alignment: usize) -> usize {
    offset.next_multiple_of(alignment)
}

impl Image {
    pub fn new(layouts: &'static [Layout]) -> Self {
        Self {
            layouts,
            bytes: Vec::new(),
            used: 0,
            nothing: None,
            placed: Vec::new(),
        }
    }

    pub fn clear(&mut self) {
        self.used = 0;
        self.nothing = None;
        self.placed.clear();
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.bytes[self.bytes.len() - self.used..]
    }

    pub fn word(&mut self, word: i32) -> Position {
        self.prepend(&word.to_le_bytes());
        Position(self.used)
    }

    pub fn text(&mut self, text: &[u8]) -> Position {
        match (text.is_empty(), self.nothing) {
            (true, Some(nothing)) => nothing,
            (true, None) => {
                let nothing = self.sequence(text, 0);
                self.nothing = Some(nothing);
                nothing
            }
            (false, _) => self.sequence(text, text.len()),
        }
    }

    pub fn links(&mut self, targets: &[Position]) -> Position {
        match targets.is_empty() {
            true => self.text(&[]),
            false => {
                let first = aligned(self.used + targets.len() * WORD, WORD);
                let links: Vec<u8> = targets
                    .iter()
                    .enumerate()
                    .flat_map(|(index, target)| link(first - index * WORD, *target))
                    .collect();
                self.sequence(&links, targets.len())
            }
        }
    }

    pub fn table(&mut self, layout: usize, fields: &[Field]) -> Position {
        let shape = &self.layouts[layout];
        let size = shape.table_bytes();
        let start = aligned(self.used + size - WORD, WORD) + WORD;
        let mut table = [0; LARGEST_TABLE];
        fields.iter().enumerate().for_each(|(index, field)| {
            let slot = shape.slot(index);
            let mut put = |bytes: &[u8]| table[slot..][..bytes.len()].copy_from_slice(bytes);
            match *field {
                Field::Absent => {}
                Field::Byte(byte) => put(&[byte]),
                Field::Short(short) => put(&short.to_le_bytes()),
                Field::Word(word) => put(&word.to_le_bytes()),
                Field::Link(target) => put(&link(start - slot, target)),
            }
        });
        self.pad(start - self.used - size);
        self.prepend(&table[..size]);
        self.placed.push(Placed { start, layout });
        Position(start)
    }

    pub fn finish(&mut self, contents: Position, identifier: u32, version: u64) {
        let root = self.table(0, &[Field::Link(contents)]);
        let layouts = self.layouts;
        layouts.iter().rev().for_each(|layout| {
            layout
                .shape
                .iter()
                .rev()
                .for_each(|entry| self.prepend(&entry.to_le_bytes()));
        });
        self.point_tables_at_layouts();
        let start = aligned(self.used + HEADER_BYTES, HEADER_BYTES);
        self.pad(start - self.used - HEADER_BYTES);
        self.prepend(&identifier.to_le_bytes());
        self.prepend(&link(start, root));
        self.prepend(&version.to_le_bytes());
    }

    fn point_tables_at_layouts(&mut self) {
        let length = self.bytes.len();
        let starts: Vec<usize> = self
            .layouts
            .iter()
            .scan(self.used, |start, layout| {
                let current = *start;
                *start -= layout.bytes();
                Some(current)
            })
            .collect();
        for Placed { start, layout } in self.placed.drain(..) {
            let distance = (starts[layout] - start) as i32;
            self.bytes[length - start..][..WORD].copy_from_slice(&distance.to_le_bytes());
        }
    }

    fn sequence(&mut self, contents: &[u8], count: usize) -> Position {
        let start = aligned(self.used + contents.len(), WORD);
        self.pad(start - self.used - contents.len());
        self.prepend(contents);
        self.word(count as i32)
    }

    fn pad(&mut self, count: usize) {
        self.prepend(&[0; HEADER_BYTES][..count]);
    }

    fn prepend(&mut self, bytes: &[u8]) {
        self.make_room(bytes.len());
        let start = self.bytes.len() - self.used - bytes.len();
        self.bytes[start..][..bytes.len()].copy_from_slice(bytes);
        self.used += bytes.len();
    }

    fn make_room(&mut self, count: usize) {
        let needed = self.used + count;
        if needed > self.bytes.len() {
            let mut roomier = vec![0; needed.next_power_of_two()];
            let start = roomier.len() - self.used;
            roomier[start..].copy_from_slice(self.as_slice());
            self.bytes = roomier;
        }
    }
}

fn link(from: usize, Position(target): Position) -> [u8; WORD] {
    ((from - target) as u32).to_le_bytes()
}

fn at<const N: usize>(bytes: &[u8], offset: usize) -> Option<[u8; N]> {
    bytes.get(offset..)?.first_chunk().copied()
}

fn word_at(bytes: &[u8], offset: usize) -> Option<usize> {
    at(bytes, offset).map(|word| u32::from_le_bytes(word) as usize)
}

fn follow(bytes: &[u8], slot: usize) -> Option<usize> {
    slot.checked_add(word_at(bytes, slot)?)
}

pub fn version_of(image: &[u8]) -> Option<u64> {
    at(image, 0).map(u64::from_le_bytes)
}

#[derive(Clone, Copy)]
pub struct Table<'a> {
    bytes: &'a [u8],
    start: usize,
    layout: usize,
}

impl<'a> Table<'a> {
    pub fn root(image: &'a [u8], identifier: u32) -> Option<Self> {
        let bytes = image.get(PREFIX_BYTES..)?;
        word_at(bytes, WORD).filter(|found| *found == identifier as usize)?;
        Self::linked(bytes, 0)?.table(0)
    }

    pub fn byte(&self, field: usize) -> Option<u8> {
        at(self.bytes, self.slot(field)?).map(u8::from_le_bytes)
    }

    pub fn short(&self, field: usize) -> Option<u16> {
        at(self.bytes, self.slot(field)?).map(u16::from_le_bytes)
    }

    pub fn word(&self, field: usize) -> Option<i32> {
        at(self.bytes, self.slot(field)?).map(i32::from_le_bytes)
    }

    pub fn text(&self, field: usize) -> Option<&'a [u8]> {
        self.sequence(field, 1)
            .map(|sequence| &self.bytes[sequence])
    }

    pub fn table(&self, field: usize) -> Option<Table<'a>> {
        Self::linked(self.bytes, self.slot(field)?)
    }

    pub fn linked_word(&self, field: usize) -> Option<i32> {
        at(self.bytes, follow(self.bytes, self.slot(field)?)?).map(i32::from_le_bytes)
    }

    pub fn tables(&self, field: usize) -> Option<Tables<'a>> {
        self.sequence(field, WORD).map(|links| Tables {
            bytes: self.bytes,
            links,
        })
    }

    pub fn alternative(&self, tag: usize) -> Option<usize> {
        self.byte(tag).filter(|tag| *tag > 0).map(|_| tag + 1)
    }

    fn linked(bytes: &'a [u8], slot: usize) -> Option<Self> {
        let start = follow(bytes, slot)?;
        let distance = at(bytes, start).map(i32::from_le_bytes)?;
        let layout = start.checked_add_signed(-(distance as isize))?;
        Some(Self {
            bytes,
            start,
            layout,
        })
    }

    fn slot(&self, field: usize) -> Option<usize> {
        let short =
            |offset| at(self.bytes, offset).map(|entry| usize::from(u16::from_le_bytes(entry)));
        let entry = (field + 2) * size_of::<u16>();
        short(self.layout)
            .filter(|bytes| entry < *bytes)
            .and_then(|_| short(self.layout + entry))
            .filter(|slot| *slot >= WORD)
            .map(|slot| self.start + slot)
    }

    fn sequence(&self, field: usize, width: usize) -> Option<Range<usize>> {
        let start = follow(self.bytes, self.slot(field)?)?;
        let count = word_at(self.bytes, start)?;
        let contents = start + WORD..start + WORD + count.checked_mul(width)?;
        self.bytes.get(contents.clone()).map(|_| contents)
    }
}

pub struct Tables<'a> {
    bytes: &'a [u8],
    links: Range<usize>,
}

impl<'a> Tables<'a> {
    pub fn count(&self) -> usize {
        self.links.len() / WORD
    }

    pub fn get(&self, index: usize) -> Option<Table<'a>> {
        self.links
            .clone()
            .step_by(WORD)
            .nth(index)
            .and_then(|slot| Table::linked(self.bytes, slot))
    }
}
