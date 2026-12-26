use std::collections::BTreeMap;

use bytes::Bytes;

use crate::text::{visible, wrapped};

const TABLE: &str = include_str!("manual/options.txt");
const DEPRECATED: &str = "Deprecated";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    None,
    String,
    Int,
    Bytes,
}

impl Kind {
    fn read(word: &str) -> Option<Self> {
        match word {
            "None" => Some(Self::None),
            "String" => Some(Self::String),
            "Int" => Some(Self::Int),
            "Bytes" => Some(Self::Bytes),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Switch {
    pub code: i32,
    pub name: &'static str,
    pub kind: Kind,
    comment: &'static str,
    parameter: &'static str,
}

impl Switch {
    fn read(lines: &[&'static str]) -> Option<Self> {
        let [heading, comment, parameter] = lines else {
            None?
        };
        let mut heading = heading.split(' ');
        Some(Self {
            code: heading.next()?.parse().ok()?,
            name: heading.next()?,
            kind: Kind::read(heading.next()?)?,
            comment,
            parameter,
        })
    }

    fn is_documented(&self) -> bool {
        !self.comment.is_empty() && !self.comment.starts_with(DEPRECATED)
    }

    fn explanation(&self) -> String {
        let parameter = match self.kind {
            Kind::None => String::new(),
            _ => format!(" {}", self.parameter),
        };
        wrapped(&format!("{} - {}{parameter}\n", self.name, self.comment))
    }

    fn value(&self, argument: Option<&Bytes>) -> Result<Option<Bytes>, Refusal> {
        match (self.kind, argument) {
            (Kind::None, None) => Ok(None),
            (Kind::None, Some(_)) => Err(Refusal::Unexpected),
            (_, None) => Err(Refusal::Missing),
            (Kind::Int, Some(argument)) => {
                let number = std::str::from_utf8(argument).ok();
                let number = number.and_then(|text| text.trim_ascii_start().parse::<i64>().ok());
                let number = number.ok_or_else(|| Refusal::NotANumber(argument.clone()))?;
                Ok(Some(Bytes::copy_from_slice(&number.to_le_bytes())))
            }
            (Kind::String | Kind::Bytes, Some(argument)) => Ok(Some(argument.clone())),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    Unknown(Bytes),
    Unexpected,
    Missing,
    NotANumber(Bytes),
}

impl Refusal {
    pub fn complaint(&self) -> Vec<u8> {
        let around = |before: &str, word: &[u8], after: &str| {
            let word = word.split(|byte| *byte == 0).next().unwrap_or_default();
            [before.as_bytes(), word, after.as_bytes()].concat()
        };
        match self {
            Self::Unknown(name) => around(
                "ERROR: invalid option '",
                name,
                "'. Try `help options' for a list of available options.\n",
            ),
            Self::Unexpected => b"ERROR: option did not expect a parameter\n".into(),
            Self::Missing => b"ERROR: option expected a parameter\n".into(),
            Self::NotANumber(text) => {
                around("ERROR: could not parse value `", text, "' as an integer\n")
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Chosen {
    pub code: i32,
    pub value: Option<Bytes>,
}

pub struct Catalogue(BTreeMap<&'static str, Switch>);

impl Default for Catalogue {
    fn default() -> Self {
        let lines: Vec<_> = TABLE.lines().collect();
        let switches = lines.chunks(3).filter_map(Switch::read);
        Self(switches.map(|switch| (switch.name, switch)).collect())
    }
}

impl Catalogue {
    fn documented(&self) -> impl Iterator<Item = &Switch> {
        self.0.values().filter(|switch| switch.is_documented())
    }

    pub fn names(&self) -> impl Iterator<Item = &'static str> {
        self.documented().map(|switch| switch.name)
    }

    pub fn explanation(&self) -> String {
        self.documented().map(Switch::explanation).collect()
    }

    pub fn find(&self, name: &Bytes) -> Result<&Switch, Refusal> {
        let known = std::str::from_utf8(name).ok();
        known
            .and_then(|name| self.0.get(name))
            .ok_or_else(|| Refusal::Unknown(name.clone()))
    }

    pub fn choose(&self, name: &Bytes, argument: Option<&Bytes>) -> Result<Chosen, Refusal> {
        let switch = self.find(name)?;
        Ok(Chosen {
            code: switch.code,
            value: switch.value(argument)?,
        })
    }

    pub fn listing(&self, switches: &Switches) -> String {
        let enabled = self.0.values().filter_map(|switch| {
            let value = switches.0.get(&switch.code)?;
            Some(match value {
                Some(value) => format!("{}: `{}'\n", switch.name, visible(value)),
                None => format!("{}\n", switch.name),
            })
        });
        enabled.collect()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Switches(BTreeMap<i32, Option<Bytes>>);

impl Switches {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn enabled(&self) -> impl Iterator<Item = Chosen> + '_ {
        self.0.iter().map(|(code, value)| Chosen {
            code: *code,
            value: value.clone(),
        })
    }

    pub fn enable(&mut self, chosen: Chosen) {
        self.0.insert(chosen.code, chosen.value);
    }

    pub fn disable(&mut self, code: i32) {
        self.0.remove(&code);
    }
}
