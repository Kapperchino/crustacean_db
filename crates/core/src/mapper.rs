use bytes::Bytes;

use crate::{error::ErrorCode, key::KeyRange, protocol::Row, tuple};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Piece {
    Literal(Bytes),
    FromKey(usize),
    FromValue(usize),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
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

impl Piece {
    fn parse(element: &Bytes) -> Result<Self, ErrorCode> {
        let text = tuple::text(element).and_then(|text| String::from_utf8(text).ok());
        let reference = |opening: &str| {
            text.as_deref()
                .and_then(|text| text.strip_prefix(opening))
                .and_then(|text| text.strip_suffix("]}"))
                .map(|index| index.parse().map_err(|_| ErrorCode::MAPPER_BAD_INDEX))
        };
        match (text.as_deref(), reference("{K["), reference("{V[")) {
            (_, Some(index), _) => index.map(Self::FromKey),
            (_, _, Some(index)) => index.map(Self::FromValue),
            (Some("{...}"), _, _) => Err(ErrorCode::MAPPER_BAD_RANGE_DESCRIPTOR),
            (Some(text), _, _) => Ok(Self::Literal(tuple::with_text(
                element,
                text.replace("{{", "{").replace("}}", "}").as_bytes(),
            ))),
            (None, _, _) => Ok(Self::Literal(element.clone())),
        }
    }
}

impl TryFrom<&Bytes> for Mapper {
    type Error = ErrorCode;

    fn try_from(packed: &Bytes) -> Result<Self, ErrorCode> {
        let elements = tuple::elements(packed).ok_or(ErrorCode::MAPPER_NOT_TUPLE)?;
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
    pub fn target(&self, row: &Row) -> Result<Target, ErrorCode> {
        let pick = |source: &Bytes, index: usize, invalid: ErrorCode| {
            tuple::elements(source)
                .ok_or(invalid)?
                .get(index)
                .cloned()
                .ok_or(ErrorCode::MAPPER_BAD_INDEX)
        };
        let key = self
            .pieces
            .iter()
            .map(|piece| match piece {
                Piece::Literal(element) => Ok(element.clone()),
                Piece::FromKey(index) => pick(&row.key, *index, ErrorCode::KEY_NOT_TUPLE),
                Piece::FromValue(index) => pick(&row.value, *index, ErrorCode::VALUE_NOT_TUPLE),
            })
            .collect::<Result<Vec<_>, _>>()?
            .concat();
        match self.shape {
            Shape::Point => Ok(Target::Point(key.into())),
            Shape::Range => Ok(Target::Range(KeyRange::starting_with(key.into()))),
        }
    }
}
