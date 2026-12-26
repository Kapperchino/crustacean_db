use std::{cmp::Ordering, collections::BTreeMap};

const BLANKS: [char; 4] = [' ', '\t', '\r', '\n'];
const SIGNATURE: &[u8] = b"\xef\xbb\xbf";

#[derive(Clone, Debug)]
pub struct Name(String);

impl Name {
    pub fn text(&self) -> &str {
        &self.0
    }

    fn folded(&self) -> impl Iterator<Item = i8> {
        self.0
            .bytes()
            .map(|byte| byte.to_ascii_lowercase().cast_signed())
            .chain([0])
    }
}

impl From<&str> for Name {
    fn from(text: &str) -> Self {
        Self(text.into())
    }
}

impl Ord for Name {
    fn cmp(&self, other: &Self) -> Ordering {
        self.folded().cmp(other.folded())
    }
}

impl PartialOrd for Name {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Name {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Name {}

type Section = BTreeMap<Name, String>;

#[derive(Debug, Default)]
pub struct Ini {
    sections: BTreeMap<Name, Section>,
}

enum Line<'a> {
    Section(&'a str),
    Unclosed(&'a str),
    Setting { key: &'a str, value: &'a str },
    Ignored,
}

fn trimmed(text: &str) -> &str {
    text.trim_matches(BLANKS)
}

impl<'a> Line<'a> {
    fn read(line: &'a str) -> Self {
        let line = line.trim_start_matches(BLANKS);
        match (line.chars().next(), line.split_once('=')) {
            (None | Some(';' | '#'), _) => Self::Ignored,
            (Some('['), _) => {
                let rest = line[1..].trim_start_matches(BLANKS);
                rest.split_once(']')
                    .map_or(Self::Unclosed(rest), |(name, _)| {
                        Self::Section(trimmed(name))
                    })
            }
            (_, Some((key, value))) if !key.is_empty() => Self::Setting {
                key: trimmed(key),
                value: trimmed(value),
            },
            _ => Self::Ignored,
        }
    }
}

enum Heading {
    Whole(String),
    Unclosed(String),
}

impl Heading {
    fn followed_by(self, line: &str) -> Self {
        match self {
            Self::Whole(name) => Self::Whole(name),
            Self::Unclosed(name) => Self::Unclosed(name + line),
        }
    }

    fn settled(self, line: &str) -> String {
        match self {
            Self::Whole(name) => name,
            Self::Unclosed(name) => {
                let end = line.find('=').unwrap_or(line.len());
                name + line[..end].trim_end_matches(BLANKS)
            }
        }
    }
}

struct Reading {
    ini: Ini,
    heading: Heading,
}

impl Reading {
    fn with(mut self, line: &str) -> Self {
        let heading = match Line::read(line) {
            Line::Ignored => self.heading.followed_by(line),
            Line::Unclosed(name) => Heading::Unclosed(name.into()),
            Line::Section(name) => {
                self.ini.sections.entry(name.into()).or_default();
                Heading::Whole(name.into())
            }
            Line::Setting { key, value } => {
                let name = self.heading.settled(line);
                let section = self.ini.sections.entry(name.as_str().into()).or_default();
                section.insert(key.into(), value.into());
                Heading::Whole(name)
            }
        };
        Self { heading, ..self }
    }
}

impl Ini {
    pub fn read(contents: &[u8]) -> Self {
        let contents = contents.strip_prefix(SIGNATURE).unwrap_or(contents);
        let contents = contents.split(|byte| *byte == 0).next().unwrap_or_default();
        let contents = String::from_utf8_lossy(contents);
        let start = Reading {
            ini: Self::default(),
            heading: Heading::Whole(String::new()),
        };
        contents
            .split_inclusive(['\n', '\r'])
            .fold(start, Reading::with)
            .ini
    }

    pub fn value(&self, section: &str, key: &str) -> Option<&str> {
        let section = self.sections.get(&section.into())?;
        section.get(&key.into()).map(String::as_str)
    }

    pub fn has(&self, section: &str) -> bool {
        self.sections.contains_key(&section.into())
    }

    pub fn sections(&self) -> impl Iterator<Item = &str> {
        self.sections.keys().map(Name::text)
    }

    pub fn keys(&self, section: &str) -> impl Iterator<Item = &Name> {
        let section = self.sections.get(&section.into());
        section.into_iter().flat_map(BTreeMap::keys)
    }

    pub fn first_value(&self, sections: &[&str], key: &str) -> Option<&str> {
        let underscored = key.replace('-', "_");
        sections.iter().find_map(|section| {
            self.value(section, key)
                .or_else(|| self.value(section, &underscored))
        })
    }

    pub fn truth(&self, section: &str, key: &str) -> Option<bool> {
        let value = self.value(section, key)?.to_ascii_lowercase();
        match value.as_bytes() {
            [b't' | b'y' | b'1', ..] | [b'o', b'n', ..] => Some(true),
            [b'f' | b'n' | b'0', ..] | [b'o', b'f', ..] => Some(false),
            _ => None,
        }
    }

    pub fn number(&self, section: &str, key: &str) -> Option<i64> {
        let value = self.value(section, key).filter(|value| value.len() < 64)?;
        let hexadecimal = value
            .strip_prefix("0x")
            .or_else(|| value.strip_prefix("0X"));
        match (hexadecimal, value) {
            (_, "") => None,
            (Some(digits), _) => i64::from_str_radix(digits, 16).ok(),
            (None, digits) => digits.parse().ok(),
        }
    }
}
