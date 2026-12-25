use std::fmt::{Display, Formatter, Result, Write};

pub type Label<'a> = Option<&'a [u8]>;

const UNDEFINED: &[u8] = b"<undefined>";

pub const ZONE: &[u8] = b"zoneid";
pub const DATA_CENTER: &[u8] = b"dcid";
pub const PROCESS: &[u8] = b"processid";
pub const DATA_HALL: &[u8] = b"data_hall";

pub struct Printable<'a>(pub Label<'a>);

impl Display for Printable<'_> {
    fn fmt(&self, formatter: &mut Formatter) -> Result {
        match self.0 {
            None => formatter.write_str("[not set]"),
            Some(label) => label.iter().try_for_each(|byte| match byte {
                b'\\' => formatter.write_str("\\\\"),
                b' '..=b'~' => formatter.write_char(char::from(*byte)),
                _ => write!(formatter, "\\x{byte:02x}"),
            }),
        }
    }
}

pub fn described(localities: &[&Locality], name: &[u8]) -> Vec<u8> {
    let values = localities
        .iter()
        .map(|locality| locality.label(name).unwrap_or(b"[unset]"));
    match localities {
        [] => b"[no items]".to_vec(),
        _ => values.collect::<Vec<&[u8]>>().join(&b','),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Attribute<'a> {
    pub name: &'a [u8],
    pub value: Label<'a>,
}

impl<'a> Attribute<'a> {
    pub fn tag(&self) -> &'a [u8] {
        self.value.unwrap_or(UNDEFINED)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Locality<'a>(Vec<Attribute<'a>>);

impl<'a> Locality<'a> {
    pub fn attributes(&self) -> &[Attribute<'a>] {
        &self.0
    }

    pub fn label(&self, name: &[u8]) -> Label<'a> {
        self.attribute(name).and_then(|attribute| attribute.value)
    }

    pub fn tag(&self, name: &[u8]) -> Option<&'a [u8]> {
        self.attribute(name).map(Attribute::tag)
    }

    fn attribute(&self, name: &[u8]) -> Option<&Attribute<'a>> {
        self.0.iter().find(|attribute| attribute.name == name)
    }
}

impl<'a> FromIterator<Attribute<'a>> for Locality<'a> {
    fn from_iter<I: IntoIterator<Item = Attribute<'a>>>(attributes: I) -> Self {
        let mut sorted: Vec<Attribute> = attributes.into_iter().collect();
        sorted.sort_by_key(|attribute| attribute.name);
        Self(sorted)
    }
}
