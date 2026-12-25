use std::ops::Range;

use crate::record::Record;

const FROM_PREVIOUS: u8 = 0x80;
const ERASED: u8 = 0x40;
const HAS_VALUE: u8 = 0x20;
const FORMAT: u8 = 0x03;
const FLAGS_SIZE: usize = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Neighbour {
    Previous,
    Next,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    Live,
    Erased,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Lengths {
    prefix: usize,
    suffix: usize,
    value: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Format {
    ByteValue,
    ShortValue,
    LongValue,
    LongKey,
}

impl Format {
    fn of(lengths: Lengths) -> Self {
        match (lengths.prefix.max(lengths.suffix), lengths.value) {
            (0x100.., _) => Self::LongKey,
            (_, 0..=0xff) => Self::ByteValue,
            (_, 0x100..=0xffff) => Self::ShortValue,
            _ => Self::LongValue,
        }
    }

    fn from_flags(flags: u8) -> Self {
        match flags & FORMAT {
            0 => Self::ByteValue,
            1 => Self::ShortValue,
            2 => Self::LongValue,
            _ => Self::LongKey,
        }
    }

    fn code(self) -> u8 {
        match self {
            Self::ByteValue => 0,
            Self::ShortValue => 1,
            Self::LongValue => 2,
            Self::LongKey => 3,
        }
    }

    fn size(self) -> usize {
        match self {
            Self::ByteValue => 3,
            Self::ShortValue => 4,
            Self::LongValue => 6,
            Self::LongKey => 8,
        }
    }

    fn read(self, bytes: &[u8]) -> Lengths {
        let short = |at: usize| usize::from(u16::from_le_bytes([bytes[at], bytes[at + 1]]));
        let long = |at: usize| short(at) | short(at + 2) << 16;
        let of_short_key = |value: usize| Lengths {
            prefix: usize::from(bytes[0]),
            suffix: usize::from(bytes[1]),
            value,
        };
        match self {
            Self::ByteValue => of_short_key(usize::from(bytes[2])),
            Self::ShortValue => of_short_key(short(2)),
            Self::LongValue => of_short_key(long(2)),
            Self::LongKey => Lengths {
                prefix: short(0),
                suffix: short(2),
                value: long(4),
            },
        }
    }

    fn write(self, lengths: Lengths, bytes: &mut [u8]) {
        let value = (lengths.value as u32).to_le_bytes();
        match self {
            Self::ByteValue | Self::ShortValue | Self::LongValue => {
                bytes[0] = lengths.prefix as u8;
                bytes[1] = lengths.suffix as u8;
                bytes[2..].copy_from_slice(&value[..self.size() - 2]);
            }
            Self::LongKey => {
                bytes[..2].copy_from_slice(&(lengths.prefix as u16).to_le_bytes());
                bytes[2..4].copy_from_slice(&(lengths.suffix as u16).to_le_bytes());
                bytes[4..].copy_from_slice(&value);
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Overhead {
    Actual,
    Worst,
}

#[derive(Clone, Copy, Debug)]
pub struct Delta<'a> {
    flags: u8,
    lengths: Lengths,
    contents: &'a [u8],
}

impl<'a> Delta<'a> {
    pub fn at(bytes: &'a [u8]) -> Self {
        Self::checked(bytes).expect("a checked page holds whole records")
    }

    pub fn checked(bytes: &'a [u8]) -> Option<Self> {
        let flags = *bytes.first()?;
        let format = Format::from_flags(flags);
        let start = FLAGS_SIZE + format.size();
        let lengths = format.read(bytes.get(FLAGS_SIZE..start)?);
        let contents = bytes.get(start..start + lengths.value + lengths.suffix)?;
        Some(Self {
            flags,
            lengths,
            contents,
        })
    }

    pub fn size(&self) -> usize {
        FLAGS_SIZE + Format::from_flags(self.flags).size() + self.contents.len()
    }

    pub fn neighbour(&self) -> Neighbour {
        match self.flags & FROM_PREVIOUS {
            0 => Neighbour::Next,
            _ => Neighbour::Previous,
        }
    }

    pub fn presence(&self) -> Presence {
        match self.flags & ERASED {
            0 => Presence::Live,
            _ => Presence::Erased,
        }
    }

    pub fn prefix_length(&self) -> usize {
        self.lengths.prefix
    }

    pub fn suffix(&self) -> &'a [u8] {
        &self.contents[self.lengths.value..]
    }

    pub fn value_range(&self) -> Option<Range<usize>> {
        let start = self.size() - self.contents.len();
        self.value().map(|value| start..start + value.len())
    }

    pub fn value(&self) -> Option<&'a [u8]> {
        (self.flags & HAS_VALUE != 0).then(|| &self.contents[..self.lengths.value])
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Encoding<'a> {
    record: Record<'a>,
    neighbour: Neighbour,
    lengths: Lengths,
}

impl<'a> Encoding<'a> {
    pub fn new(record: Record<'a>, neighbour: Neighbour, prefix: usize) -> Self {
        Self {
            record,
            neighbour,
            lengths: Lengths {
                prefix,
                suffix: record.key.len() - prefix,
                value: record.value_bytes(),
            },
        }
    }

    pub fn size(&self, overhead: Overhead) -> usize {
        let key = self.record.key.len();
        let format = Format::of(match overhead {
            Overhead::Actual => self.lengths,
            Overhead::Worst => Lengths {
                prefix: key,
                suffix: key,
                ..self.lengths
            },
        });
        FLAGS_SIZE + format.size() + self.lengths.suffix + self.lengths.value
    }

    pub fn write(&self, target: &mut [u8]) -> Option<usize> {
        let format = Format::of(self.lengths);
        let source = match self.neighbour {
            Neighbour::Previous => FROM_PREVIOUS,
            Neighbour::Next => 0,
        };
        let presence = self.record.value.map_or(0, |_| HAS_VALUE);
        let value_start = FLAGS_SIZE + format.size();
        let suffix_start = value_start + self.lengths.value;
        let end = suffix_start + self.lengths.suffix;
        let target = target.get_mut(..end)?;
        target[0] = source | presence | format.code();
        format.write(self.lengths, &mut target[FLAGS_SIZE..value_start]);
        target[value_start..suffix_start].copy_from_slice(self.record.value.unwrap_or_default());
        target[suffix_start..].copy_from_slice(&self.record.key[self.lengths.prefix..]);
        Some(end)
    }
}

pub fn mark(flags: &mut u8, presence: Presence) {
    *flags = match presence {
        Presence::Live => *flags & !ERASED,
        Presence::Erased => *flags | ERASED,
    };
}
