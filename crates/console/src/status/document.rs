use std::{
    collections::BTreeMap,
    fmt::{self, Display, Formatter},
};

use crustacean_encryption::json::{Json, Member};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mismatch {
    Missing,
    Kind {
        wanted: &'static str,
        found: &'static str,
    },
}

impl Display for Mismatch {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => formatter.write_str("JSON path doesn't exist"),
            Self::Kind { wanted, found } => {
                write!(formatter, "get_value< {wanted} > called on {found} Value")
            }
        }
    }
}

pub fn arranged(json: Json) -> Json {
    match json {
        Json::Object(members) => {
            let members = members.into_iter();
            let members: BTreeMap<Vec<u8>, Json> = members
                .map(|member| (member.name, arranged(member.value)))
                .collect();
            let members = members.into_iter();
            Json::Object(
                members
                    .map(|(name, value)| Member { name, value })
                    .collect(),
            )
        }
        Json::Array(items) => Json::Array(items.into_iter().map(arranged).collect()),
        single => single,
    }
}

pub fn letters(text: &[u8]) -> String {
    text.iter().copied().map(char::from).collect()
}

pub fn bytes(letters: &str) -> Vec<u8> {
    letters.chars().map(|letter| letter as u8).collect()
}

fn kind(json: &Json) -> &'static str {
    match json {
        Json::Null => "null",
        Json::Boolean(_) => "boolean",
        Json::Integer(_) => "integer",
        Json::Real(_) => "real",
        Json::Text(_) => "string",
        Json::Array(_) => "Array",
        Json::Object(_) => "Object",
    }
}

pub trait Readable<'a>: Sized {
    const KIND: &'static str;

    fn from_json(json: &'a Json) -> Option<Self>;

    fn read(json: &'a Json) -> Result<Self, Mismatch> {
        Self::from_json(json).ok_or(Mismatch::Kind {
            wanted: Self::KIND,
            found: kind(json),
        })
    }
}

impl Readable<'_> for bool {
    const KIND: &'static str = "boolean";

    fn from_json(json: &Json) -> Option<Self> {
        match json {
            Json::Boolean(truth) => Some(*truth),
            _ => None,
        }
    }
}

impl Readable<'_> for i64 {
    const KIND: &'static str = "integer";

    fn from_json(json: &Json) -> Option<Self> {
        match json {
            Json::Integer(number) => Some(*number as Self),
            _ => None,
        }
    }
}

impl Readable<'_> for i32 {
    const KIND: &'static str = "integer";

    fn from_json(json: &Json) -> Option<Self> {
        i64::from_json(json).map(|number| number as Self)
    }
}

impl Readable<'_> for f64 {
    const KIND: &'static str = "real";

    fn from_json(json: &Json) -> Option<Self> {
        match json {
            Json::Integer(number) => Some(*number as Self),
            Json::Real(number) => Some(*number),
            _ => None,
        }
    }
}

impl Readable<'_> for String {
    const KIND: &'static str = "string";

    fn from_json(json: &Json) -> Option<Self> {
        json.as_text().map(letters)
    }
}

#[derive(Clone, Copy, Default)]
pub struct Items<'a>(&'a [Json]);

impl<'a> Readable<'a> for Items<'a> {
    const KIND: &'static str = "Array";

    fn from_json(json: &'a Json) -> Option<Self> {
        json.as_array().map(Self)
    }
}

impl<'a> Items<'a> {
    pub fn len(self) -> usize {
        self.0.len()
    }

    pub fn is_empty(self) -> bool {
        self.0.is_empty()
    }

    pub fn each<T: Readable<'a>>(self) -> impl Iterator<Item = Result<T, Mismatch>> {
        self.0.iter().map(T::read)
    }

    pub fn documents(self) -> impl Iterator<Item = Document<'a>> {
        self.0.iter().map(Document::lenient)
    }
}

#[derive(Clone, Copy, Default)]
pub struct Document<'a>(&'a [Member]);

impl<'a> Readable<'a> for Document<'a> {
    const KIND: &'static str = "Object";

    fn from_json(json: &'a Json) -> Option<Self> {
        match json {
            Json::Object(members) => Some(Self(members)),
            _ => None,
        }
    }
}

impl<'a> Document<'a> {
    fn lenient(json: &'a Json) -> Self {
        Self::from_json(json).unwrap_or_default()
    }

    pub fn len(self) -> usize {
        self.0.len()
    }

    pub fn is_empty(self) -> bool {
        self.0.is_empty()
    }

    pub fn documents(self) -> impl Iterator<Item = Self> {
        self.0.iter().map(|member| Self::lenient(&member.value))
    }

    pub fn named(self) -> impl Iterator<Item = (String, Self)> {
        self.0
            .iter()
            .map(|member| (letters(&member.name), Self::lenient(&member.value)))
    }

    fn member(self, name: &[u8]) -> Option<&'a Json> {
        let place = self
            .0
            .binary_search_by(|member| member.name.as_slice().cmp(name));
        place.ok().map(|place| &self.0[place].value)
    }

    pub fn find(self, path: &str) -> Result<Option<&'a Json>, Mismatch> {
        match path.split_once('.') {
            None => Ok(self.member(path.as_bytes())),
            Some((name, rest)) => match self.member(name.as_bytes()) {
                None => Ok(None),
                Some(inner) => Self::read(inner)?.find(rest),
            },
        }
    }

    pub fn get<T: Readable<'a>>(self, path: &str) -> Result<Option<T>, Mismatch> {
        self.find(path)?.map(T::read).transpose()
    }

    pub fn demand<T: Readable<'a>>(self, path: &str) -> Result<T, Mismatch> {
        self.get(path)?.ok_or(Mismatch::Missing)
    }

    pub fn entry(self, name: &str) -> Result<Option<Self>, Mismatch> {
        self.member(&bytes(name)).map(Self::read).transpose()
    }
}
