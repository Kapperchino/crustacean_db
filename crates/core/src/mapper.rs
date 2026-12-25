use bytes::Bytes;

use crate::{error::ErrorCode, key::KeyRange, protocol::Row, tuple};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Piece {
    Literal(Bytes),
    FromKey(Option<usize>),
    FromValue(Option<usize>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    Point,
    Range,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Target {
    Point(Bytes),
    Range(KeyRange),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mapper {
    pieces: Vec<Piece>,
    shape: Shape,
}

fn unescaped(text: &[u8], brace: u8) -> Vec<u8> {
    text.chunk_by(|first, second| *first == brace && *second == brace)
        .flat_map(|run| match run.first() {
            Some(first) if *first == brace => &run[..run.len().div_ceil(2)],
            _ => run,
        })
        .copied()
        .collect()
}

fn index(text: &[u8]) -> Option<usize> {
    let text = text.trim_ascii_start();
    let digits = text.strip_prefix(b"+").unwrap_or(text);
    let count = digits
        .iter()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    std::str::from_utf8(&digits[..count])
        .ok()?
        .parse::<i32>()
        .ok()?
        .try_into()
        .ok()
}

impl Piece {
    fn parse(element: &Bytes) -> Result<Self, ErrorCode> {
        match tuple::text(element) {
            None => Ok(Self::Literal(element.clone())),
            Some(text) => {
                let plain = unescaped(&unescaped(&text, b'{'), b'}');
                match (plain == text, text.as_slice()) {
                    (false, _) => Ok(Self::Literal(tuple::bytes(&plain))),
                    (true, [b'{', b'K', b'[', place @ .., b']', b'}']) if !place.is_empty() => {
                        Ok(Self::FromKey(index(place)))
                    }
                    (true, [b'{', b'V', b'[', place @ .., b']', b'}']) if !place.is_empty() => {
                        Ok(Self::FromValue(index(place)))
                    }
                    (true, b"{...}") => Err(ErrorCode::MAPPER_BAD_RANGE_DESCRIPTOR),
                    (true, _) => Ok(Self::Literal(element.clone())),
                }
            }
        }
    }
}

impl TryFrom<&Bytes> for Mapper {
    type Error = ErrorCode;

    fn try_from(packed: &Bytes) -> Result<Self, ErrorCode> {
        let elements = tuple::parsed(packed).ok_or(ErrorCode::MAPPER_NOT_TUPLE)?;
        let ranged = elements
            .split_last()
            .filter(|(last, _)| tuple::text(last).as_deref() == Some(b"{...}"));
        let (shape, fixed) = match ranged {
            Some((_, fixed)) => (Shape::Range, fixed),
            None => (Shape::Point, elements.as_slice()),
        };
        Ok(Self {
            pieces: fixed.iter().map(Piece::parse).collect::<Result<_, _>>()?,
            shape,
        })
    }
}

impl Mapper {
    pub fn shape(&self) -> Shape {
        self.shape
    }

    pub fn mapped(&self, key: &Bytes, value: &Bytes) -> Result<Bytes, ErrorCode> {
        let pick = |source: &Bytes, index: Option<usize>, invalid: ErrorCode| {
            let index = index.ok_or(ErrorCode::MAPPER_BAD_INDEX)?;
            tuple::parsed(source)
                .ok_or(invalid)?
                .get(index)
                .cloned()
                .ok_or(ErrorCode::MAPPER_BAD_INDEX)
        };
        self.pieces
            .iter()
            .map(|piece| match piece {
                Piece::Literal(element) => Ok(element.clone()),
                Piece::FromKey(index) => pick(key, *index, ErrorCode::KEY_NOT_TUPLE),
                Piece::FromValue(index) => pick(value, *index, ErrorCode::VALUE_NOT_TUPLE),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|pieces| pieces.concat().into())
    }

    pub fn target(&self, row: &Row) -> Result<Target, ErrorCode> {
        let mapped = self.mapped(&row.key, &row.value)?;
        Ok(match self.shape {
            Shape::Point => Target::Point(mapped),
            Shape::Range => Target::Range(KeyRange::starting_with(mapped)),
        })
    }
}
