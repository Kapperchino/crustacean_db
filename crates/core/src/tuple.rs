use bytes::Bytes;

use crate::error::ErrorCode;

const BYTES: u8 = 0x01;
const STRING: u8 = 0x02;
const ZERO: u8 = 0x14;
const SINGLE: u8 = 0x20;
const REAL: u8 = 0x21;

fn string_len(packed: &[u8], from: usize) -> Option<usize> {
    let end = from + packed.get(from..)?.iter().position(|byte| *byte == 0)?;
    match packed.get(end + 1) {
        Some(0xff) => string_len(packed, end + 2),
        _ => Some(end + 1),
    }
}

fn nested_len(packed: &[u8], from: usize) -> Option<usize> {
    match (packed.get(from)?, packed.get(from + 1)) {
        (0, Some(0xff)) => nested_len(packed, from + 2),
        (0, _) => Some(from + 1),
        _ => nested_len(packed, from + element_len(&packed[from..])?),
    }
}

fn element_len(packed: &[u8]) -> Option<usize> {
    let code = *packed.first()?;
    match code {
        0x00 | 0x26 | 0x27 => Some(1),
        BYTES | STRING => string_len(packed, 1),
        0x05 => nested_len(packed, 1),
        0x0b => packed.get(1).map(|len| 2 + usize::from(!len)),
        0x0c..=0x1c => Some(1 + usize::from(code.abs_diff(0x14))),
        0x1d => packed.get(1).map(|len| 2 + usize::from(*len)),
        SINGLE => Some(5),
        REAL => Some(9),
        0x30 => Some(17),
        0x32 => Some(11),
        0x33 => Some(13),
        _ => None,
    }
    .filter(|len| *len <= packed.len())
}

pub fn bytes(content: &[u8]) -> Bytes {
    with_text(&Bytes::from_static(&[BYTES]), content)
}

pub fn of_integer(number: i64) -> Bytes {
    let magnitude = number.unsigned_abs().to_be_bytes();
    let zeros = magnitude.iter().take_while(|byte| **byte == 0).count();
    let length = (magnitude.len() - zeros) as u8;
    let (code, digits) = match number < 0 {
        true => (ZERO - length, number.wrapping_sub(1).to_be_bytes()),
        false => (ZERO + length, magnitude),
    };
    [&[code], &digits[zeros..]].concat().into()
}

pub fn of_real(number: f64) -> Bytes {
    let bits = number.to_bits();
    let ordered = match number.is_sign_negative() {
        true => !bits,
        false => bits ^ (1 << 63),
    };
    [&[REAL], &ordered.to_be_bytes()[..]].concat().into()
}

pub fn integer(element: &[u8]) -> Option<i64> {
    let (code, digits) = element.split_first()?;
    let read = |padding: u8| {
        let mut word = [padding; 8];
        let padded = word.len().checked_sub(digits.len())?;
        word[padded..].copy_from_slice(digits);
        Some(i64::from_be_bytes(word))
    };
    let is_whole = digits.len() == usize::from(code.abs_diff(ZERO));
    match code {
        0x0c..ZERO if is_whole => read(0xff).map(|word| word.wrapping_add(1)),
        ZERO..=0x1c if is_whole => read(0),
        _ => None,
    }
}

pub fn elements(packed: &Bytes) -> Option<Vec<Bytes>> {
    match packed.is_empty() {
        true => Some(Vec::new()),
        false => {
            let len = element_len(packed)?;
            elements(&packed.slice(len..))
                .map(|rest| std::iter::once(packed.slice(..len)).chain(rest).collect())
        }
    }
}

pub fn parsed(packed: &Bytes) -> Option<Vec<Bytes>> {
    match packed.first().copied() {
        None => Some(Vec::new()),
        Some(0x00 | BYTES | STRING | 0x0c..=0x1c | 0x20 | 0x21 | 0x26 | 0x27 | 0x33) => {
            let len = element_len(packed).unwrap_or(packed.len());
            parsed(&packed.slice(len..))
                .map(|rest| std::iter::once(packed.slice(..len)).chain(rest).collect())
        }
        Some(_) => None,
    }
}

pub fn text(element: &Bytes) -> Option<Vec<u8>> {
    match element.as_ref() {
        [BYTES | STRING, body @ ..] => Some(
            body.iter()
                .scan(1u8, |previous, byte| {
                    let shown = match (*previous, *byte) {
                        (0, _) => Some(0),
                        (_, 0) => None,
                        (_, byte) => Some(byte),
                    };
                    *previous = match *previous {
                        0 => 1,
                        _ => *byte,
                    };
                    Some(shown)
                })
                .flatten()
                .collect(),
        ),
        _ => None,
    }
}

pub fn with_text(element: &Bytes, content: &[u8]) -> Bytes {
    element
        .iter()
        .take(1)
        .copied()
        .chain(content.iter().flat_map(|byte| match byte {
            0 => vec![0, 0xff],
            byte => vec![*byte],
        }))
        .chain([0])
        .collect()
}

pub fn printable(text: &[u8]) -> String {
    let letters = text.iter().map(|byte| match byte {
        b'\\' => "\\\\".into(),
        b' '..=b'~' => char::from(*byte).to_string(),
        _ => format!("\\x{byte:02x}"),
    });
    letters.collect()
}

fn ordered<const SIZE: usize>(digits: &[u8]) -> Option<[u8; SIZE]> {
    let mut digits: [u8; SIZE] = digits.try_into().ok()?;
    match digits.first()? & 0x80 {
        0 => digits.iter_mut().for_each(|digit| *digit ^= 0xff),
        _ => digits[0] ^= 0x80,
    }
    Some(digits)
}

pub fn single(element: &[u8]) -> Option<f32> {
    match element {
        [SINGLE, digits @ ..] => ordered(digits).map(f32::from_be_bytes),
        _ => None,
    }
}

pub fn real(element: &[u8]) -> Option<f64> {
    match element {
        [REAL, digits @ ..] => ordered(digits).map(f64::from_be_bytes),
        _ => None,
    }
}

fn stamp(digits: &[u8]) -> Option<String> {
    let version = i64::from_be_bytes(digits.get(..8)?.try_into().ok()?);
    let batch = i16::from_be_bytes(digits.get(8..10)?.try_into().ok()?);
    let user = i16::from_be_bytes(digits.get(10..12)?.try_into().ok()?);
    Some(format!(
        "Transaction Version: '{version}', BatchNumber: '{batch}', UserVersion : '{user}'"
    ))
}

fn described_element(element: &Bytes) -> Option<String> {
    let (code, digits) = element.split_first()?;
    match *code {
        0x00 => Some("NULL".into()),
        BYTES => text(element).map(|text| format!("'{}'", printable(&text))),
        STRING => text(element).map(|text| format!("u'{}'", printable(&text))),
        0x0c..=0x1c => integer(element).map(|number| number.to_string()),
        SINGLE => single(element).map(|number| format!("{number:.6}")),
        REAL => real(element).map(|number| format!("{number:.6}")),
        0x26 => Some("false".into()),
        0x27 => Some("true".into()),
        0x33 => stamp(digits),
        _ => None,
    }
}

pub fn described(packed: &Bytes) -> Result<String, ErrorCode> {
    let elements = parsed(packed).ok_or(ErrorCode::INVALID_TUPLE_TYPE)?;
    let texts: Option<Vec<String>> = elements.iter().map(described_element).collect();
    let texts = texts.ok_or(ErrorCode::INTERNAL_ERROR)?;
    let text = texts.join(", ");
    Ok(match texts.len() {
        0 | 1 => text,
        _ => format!("({text})"),
    })
}
