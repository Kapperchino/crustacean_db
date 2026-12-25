use std::{fmt, ops::RangeInclusive};

use crustacean_runtime::event::Value;

use crate::key::Redacted;

const INTEGERS: RangeInclusive<i128> = i64::MIN as i128..=u64::MAX as i128;
const LEADING: RangeInclusive<u32> = 0xd800..=0xdbff;
const TRAILING: RangeInclusive<u32> = 0xdc00..=0xdfff;
const BEYOND_BASIC: u32 = 0x1_0000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Malformed;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i64)]
pub enum Kind {
    Null,
    False,
    True,
    Object,
    Array,
    Text,
    Number,
}

impl From<Kind> for Value {
    fn from(kind: Kind) -> Self {
        Self::Number(kind as i64)
    }
}

#[derive(Clone, PartialEq)]
pub struct Member {
    pub name: Vec<u8>,
    pub value: Json,
}

#[derive(Clone, PartialEq)]
pub enum Json {
    Null,
    Boolean(bool),
    Integer(i128),
    Real(f64),
    Text(Vec<u8>),
    Array(Vec<Json>),
    Object(Vec<Member>),
}

impl fmt::Debug for Member {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {:?}", self.name.escape_ascii(), self.value)
    }
}

impl fmt::Debug for Json {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => formatter.write_str("Null"),
            Self::Boolean(value) => value.fmt(formatter),
            Self::Integer(value) => value.fmt(formatter),
            Self::Real(value) => value.fmt(formatter),
            Self::Text(text) => Redacted::from(text.as_slice()).fmt(formatter),
            Self::Array(items) => items.fmt(formatter),
            Self::Object(members) => members.fmt(formatter),
        }
    }
}

impl Json {
    pub fn object<const N: usize>(members: [(&str, Self); N]) -> Self {
        Self::Object(
            members
                .into_iter()
                .map(|(name, value)| Member {
                    name: name.as_bytes().to_vec(),
                    value,
                })
                .collect(),
        )
    }

    pub fn with(self, name: &str, value: Option<Self>) -> Self {
        match (self, value) {
            (Self::Object(mut members), Some(value)) => {
                members.push(Member {
                    name: name.as_bytes().to_vec(),
                    value,
                });
                Self::Object(members)
            }
            (unchanged, _) => unchanged,
        }
    }

    pub fn kind(&self) -> Kind {
        match self {
            Self::Null => Kind::Null,
            Self::Boolean(false) => Kind::False,
            Self::Boolean(true) => Kind::True,
            Self::Integer(_) | Self::Real(_) => Kind::Number,
            Self::Text(_) => Kind::Text,
            Self::Array(_) => Kind::Array,
            Self::Object(_) => Kind::Object,
        }
    }

    pub fn member(&self, name: &str) -> Option<&Self> {
        match self {
            Self::Object(members) => members
                .iter()
                .find(|member| member.name == name.as_bytes())
                .map(|member| &member.value),
            _ => None,
        }
    }

    pub fn as_integer<T: TryFrom<i128>>(&self) -> Option<T> {
        match self {
            Self::Integer(number) => T::try_from(*number).ok(),
            _ => None,
        }
    }

    pub fn as_text(&self) -> Option<&[u8]> {
        match self {
            Self::Text(text) => Some(text),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[Self]> {
        match self {
            Self::Array(items) => Some(items),
            _ => None,
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut written = Vec::new();
        self.write(&mut written);
        written
    }

    fn write(&self, written: &mut Vec<u8>) {
        match self {
            Self::Null => written.extend_from_slice(b"null"),
            Self::Boolean(truth) => written.extend_from_slice(truth.to_string().as_bytes()),
            Self::Integer(number) => written.extend_from_slice(number.to_string().as_bytes()),
            Self::Real(number) => written.extend_from_slice(format!("{number:?}").as_bytes()),
            Self::Text(text) => write_text(text, written),
            Self::Array(items) => {
                written.push(b'[');
                items.iter().enumerate().for_each(|(index, item)| {
                    separate(index, written);
                    item.write(written);
                });
                written.push(b']');
            }
            Self::Object(members) => {
                written.push(b'{');
                members.iter().enumerate().for_each(|(index, member)| {
                    separate(index, written);
                    write_text(&member.name, written);
                    written.push(b':');
                    member.value.write(written);
                });
                written.push(b'}');
            }
        }
    }
}

fn separate(index: usize, written: &mut Vec<u8>) {
    if index > 0 {
        written.push(b',');
    }
}

fn write_text(text: &[u8], written: &mut Vec<u8>) {
    written.push(b'"');
    text.iter().for_each(|byte| match byte {
        b'"' | b'\\' => written.extend_from_slice(&[b'\\', *byte]),
        0x08 => written.extend_from_slice(b"\\b"),
        b'\t' => written.extend_from_slice(b"\\t"),
        b'\n' => written.extend_from_slice(b"\\n"),
        0x0c => written.extend_from_slice(b"\\f"),
        b'\r' => written.extend_from_slice(b"\\r"),
        0x00..=0x1f => written.extend_from_slice(format!("\\u{byte:04X}").as_bytes()),
        _ => written.push(*byte),
    });
    written.push(b'"');
}

impl TryFrom<&[u8]> for Json {
    type Error = Malformed;

    fn try_from(contents: &[u8]) -> Result<Self, Malformed> {
        let mut reader = Reader(contents);
        let root = reader.value()?;
        reader.skip_space();
        match reader.0.is_empty() {
            true => Ok(root),
            false => Err(Malformed),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Progress {
    Open,
    Closed,
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn value(&mut self) -> Result<Json, Malformed> {
        self.skip_space();
        match self.0.first() {
            Some(b'n') => self.literal(b"null", Json::Null),
            Some(b't') => self.literal(b"true", Json::Boolean(true)),
            Some(b'f') => self.literal(b"false", Json::Boolean(false)),
            Some(b'"') => self.text().map(Json::Text),
            Some(b'[') => self.sequence(b"[", b']', Self::value).map(Json::Array),
            Some(b'{') => self.sequence(b"{", b'}', Self::member).map(Json::Object),
            _ => self.number(),
        }
    }

    fn member(&mut self) -> Result<Member, Malformed> {
        self.skip_space();
        let name = self.text()?;
        self.skip_space();
        self.expect(b":")?;
        let value = self.value()?;
        Ok(Member { name, value })
    }

    fn sequence<T>(
        &mut self,
        start: &[u8],
        end: u8,
        item: impl Fn(&mut Self) -> Result<T, Malformed>,
    ) -> Result<Vec<T>, Malformed> {
        self.expect(start)?;
        self.skip_space();
        let mut items = Vec::new();
        let mut progress = match self.expect(&[end]) {
            Ok(()) => Progress::Closed,
            Err(Malformed) => Progress::Open,
        };
        while progress == Progress::Open {
            items.push(item(self)?);
            self.skip_space();
            progress = match self.byte()? {
                b',' => Progress::Open,
                byte if byte == end => Progress::Closed,
                _ => Err(Malformed)?,
            };
        }
        Ok(items)
    }

    fn text(&mut self) -> Result<Vec<u8>, Malformed> {
        self.expect(b"\"")?;
        let mut text = Vec::new();
        let mut progress = Progress::Open;
        while progress == Progress::Open {
            text.extend_from_slice(self.run(|byte| !matches!(byte, b'"' | b'\\' | 0x00..=0x1f)));
            progress = match self.byte()? {
                b'"' => Progress::Closed,
                b'\\' => {
                    text.extend(self.escape()?);
                    Progress::Open
                }
                _ => Err(Malformed)?,
            };
        }
        Ok(text)
    }

    fn escape(&mut self) -> Result<Vec<u8>, Malformed> {
        match self.byte()? {
            byte @ (b'"' | b'\\' | b'/') => Ok(vec![byte]),
            b'b' => Ok(vec![0x08]),
            b'f' => Ok(vec![0x0c]),
            b'n' => Ok(vec![b'\n']),
            b'r' => Ok(vec![b'\r']),
            b't' => Ok(vec![b'\t']),
            b'u' => self.code_point().map(encode),
            _ => Err(Malformed),
        }
    }

    fn code_point(&mut self) -> Result<u32, Malformed> {
        let first = self.code_unit()?;
        match LEADING.contains(&first) {
            false => Ok(first),
            true => {
                self.expect(b"\\u")?;
                let second = self.code_unit()?;
                let offset = (first - LEADING.start()) << 10;
                match TRAILING.contains(&second) {
                    true => Ok(BEYOND_BASIC + offset + second - TRAILING.start()),
                    false => Err(Malformed),
                }
            }
        }
    }

    fn code_unit(&mut self) -> Result<u32, Malformed> {
        self.take(4)?.iter().try_fold(0, |unit, digit| {
            let digit = char::from(*digit).to_digit(16).ok_or(Malformed)?;
            Ok(unit * 16 + digit)
        })
    }

    fn number(&mut self) -> Result<Json, Malformed> {
        let start = self.0;
        self.accept(b"-");
        let whole = self.digits()?;
        let fraction = self.accept(b".").map(|_| self.digits()).transpose()?;
        let exponent = self.accept(b"eE").map(|_| self.exponent()).transpose()?;
        let number = &start[..start.len() - self.0.len()];
        let number = std::str::from_utf8(number).map_err(|_| Malformed)?;
        match (whole, fraction, exponent) {
            ([b'0', _, ..], _, _) => Err(Malformed),
            (_, None, None) => integer(number),
            _ => real(number),
        }
    }

    fn exponent(&mut self) -> Result<&'a [u8], Malformed> {
        self.accept(b"+-");
        self.digits()
    }

    fn digits(&mut self) -> Result<&'a [u8], Malformed> {
        Some(self.run(|byte| byte.is_ascii_digit()))
            .filter(|digits| !digits.is_empty())
            .ok_or(Malformed)
    }

    fn literal(&mut self, spelling: &[u8], value: Json) -> Result<Json, Malformed> {
        self.expect(spelling).map(|()| value)
    }

    fn skip_space(&mut self) {
        self.run(|byte| matches!(byte, b' ' | b'\n' | b'\r' | b'\t'));
    }

    fn run(&mut self, belongs: impl Fn(&u8) -> bool) -> &'a [u8] {
        let length = self.0.iter().take_while(|byte| belongs(byte)).count();
        let (run, rest) = self.0.split_at(length);
        self.0 = rest;
        run
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8], Malformed> {
        let (taken, rest) = self.0.split_at_checked(length).ok_or(Malformed)?;
        self.0 = rest;
        Ok(taken)
    }

    fn byte(&mut self) -> Result<u8, Malformed> {
        self.take(1).map(|taken| taken[0])
    }

    fn accept(&mut self, allowed: &[u8]) -> Option<u8> {
        let next = self.0.first().filter(|byte| allowed.contains(byte))?;
        self.0 = &self.0[1..];
        Some(*next)
    }

    fn expect(&mut self, wanted: &[u8]) -> Result<(), Malformed> {
        self.0 = self.0.strip_prefix(wanted).ok_or(Malformed)?;
        Ok(())
    }
}

fn integer(number: &str) -> Result<Json, Malformed> {
    number
        .parse()
        .ok()
        .filter(|number| INTEGERS.contains(number))
        .map_or_else(|| real(number), |number| Ok(Json::Integer(number)))
}

fn real(number: &str) -> Result<Json, Malformed> {
    number
        .parse()
        .ok()
        .filter(|number: &f64| number.is_finite())
        .map(Json::Real)
        .ok_or(Malformed)
}

fn encode(code_point: u32) -> Vec<u8> {
    let part = |shift: u32| 0x80 | (code_point >> shift) as u8 & 0x3f;
    match code_point {
        0..=0x7f => vec![code_point as u8],
        0x80..=0x7ff => vec![0xc0 | (code_point >> 6) as u8, part(0)],
        0x800..=0xffff => vec![0xe0 | (code_point >> 12) as u8, part(6), part(0)],
        _ => vec![0xf0 | (code_point >> 18) as u8, part(12), part(6), part(0)],
    }
}
