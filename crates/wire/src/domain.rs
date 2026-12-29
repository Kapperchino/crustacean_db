use anyhow::Result;
use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    protocol::Continuation,
    selector::{Anchor, KeySelector},
    tag::{Locality, Tag},
    version::Version,
};

use crate::{
    builder::{Builder, Position},
    inline,
    layout::Shape,
    message::Message,
    table,
    value::Value,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Flag {
    #[default]
    Off,
    On,
}

impl From<bool> for Flag {
    fn from(is_raised: bool) -> Self {
        match is_raised {
            true => Self::On,
            false => Self::Off,
        }
    }
}

impl Flag {
    pub fn raised_by<T>(cause: Option<T>) -> Self {
        cause.map_or(Self::Off, |_| Self::On)
    }

    pub(crate) fn to_byte(self) -> [u8; 1] {
        [self as u8]
    }

    pub(crate) fn from_byte([byte]: [u8; 1]) -> Self {
        match byte {
            0 => Self::Off,
            _ => Self::On,
        }
    }
}

inline!(Flag, Shape::scalar(1), Flag::to_byte, |byte| Ok(
    Flag::from_byte(byte)
));

inline!(
    Continuation,
    Shape::scalar(1),
    |continuation| match continuation {
        Continuation::Exhausted => [0u8],
        Continuation::More => [1],
    },
    |byte: [u8; 1]| Ok(match byte {
        [0] => Continuation::Exhausted,
        _ => Continuation::More,
    })
);

inline!(
    Version,
    Shape::scalar(8),
    |version: Version| version.0.to_le_bytes(),
    |bytes| Ok(Version(i64::from_le_bytes(bytes)))
);

inline!(
    Locality,
    Shape::scalar(1),
    |locality: Locality| locality.0.to_le_bytes(),
    |bytes| Ok(Locality(i8::from_le_bytes(bytes)))
);

inline!(
    Tag,
    Shape { size: 4, align: 2 },
    |tag: Tag| {
        let [low, high] = tag.id.to_le_bytes();
        let [locality] = tag.locality.0.to_le_bytes();
        [low, high, locality, 0]
    },
    |[low, high, locality, _]| Ok(Tag {
        locality: Locality(i8::from_le_bytes([locality])),
        id: u16::from_le_bytes([low, high]),
    })
);

table!(Fault => { code: u16 });

impl Value for ErrorCode {
    fn place(&self, builder: &mut Builder) -> Position {
        Fault {
            code: self.0 as u16,
        }
        .place(builder)
    }

    fn fetch(message: &Message, at: usize) -> Result<Self> {
        Fault::fetch(message, at).map(|fault| Self(i32::from(fault.code)))
    }
}

table!(Bounds => { begin: Bytes, end: Bytes });

impl Bounds {
    pub fn abbreviated(begin: &Bytes, end: &Bytes) -> Self {
        match successor(begin) == end {
            true => Self {
                begin: end.clone(),
                end: Bytes::new(),
            },
            false => Self {
                begin: begin.clone(),
                end: end.clone(),
            },
        }
    }

    pub fn expanded(self) -> Self {
        match (self.end.is_empty(), self.begin.split_last()) {
            (true, Some((_, key))) => Self {
                begin: self.begin.slice_ref(key),
                end: self.begin,
            },
            _ => self,
        }
    }
}

impl Value for KeyRange {
    fn place(&self, builder: &mut Builder) -> Position {
        Bounds::abbreviated(self.begin(), self.end()).place(builder)
    }

    fn fetch(message: &Message, at: usize) -> Result<Self> {
        let Bounds { begin, end } = Bounds::fetch(message, at)?.expanded();
        Ok(Self::new(begin, end)?)
    }
}

table!(Selection => { key: Bytes, or_equal: Flag, offset: i32 });

impl Value for KeySelector {
    fn place(&self, builder: &mut Builder) -> Position {
        Selection {
            key: self.key.clone(),
            or_equal: match self.anchor {
                Anchor::BeforeKey => Flag::Off,
                Anchor::AfterKey => Flag::On,
            },
            offset: self.offset,
        }
        .place(builder)
    }

    fn fetch(message: &Message, at: usize) -> Result<Self> {
        Selection::fetch(message, at).map(|selection| Self {
            key: selection.key,
            anchor: match selection.or_equal {
                Flag::Off => Anchor::BeforeKey,
                Flag::On => Anchor::AfterKey,
            },
            offset: selection.offset,
        })
    }
}
