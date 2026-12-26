use bytes::Bytes;
use crustacean_core::error::ErrorCode;

const COMPATIBILITY_MASK: u64 = !0xffff;
const ESCAPE: u8 = b'\\';

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Protocol(pub u64);

impl Protocol {
    pub fn family(self) -> u64 {
        self.0 & COMPATIBILITY_MASK
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    BuiltIn,
    Loaded,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Library {
    pub protocol: Protocol,
    pub origin: Origin,
}

impl Library {
    pub fn replaces(&self, other: &Self) -> bool {
        self.protocol > other.protocol
            || self.protocol.family() != other.protocol.family()
            || (self.protocol == other.protocol && self.origin == Origin::BuiltIn)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transition {
    Upgrade,
    Switch,
}

impl Transition {
    pub fn between(current: Option<Protocol>, next: Protocol) -> Self {
        match current.is_some_and(|current| current.family() == next.family()) {
            true => Self::Upgrade,
            false => Self::Switch,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reading {
    Plain,
    Escaped,
}

struct OptionValues {
    values: Vec<Vec<u8>>,
    reading: Reading,
}

impl OptionValues {
    fn take(mut self, byte: u8, separator: u8) -> Result<Self, ErrorCode> {
        let is_special = byte == ESCAPE || byte == separator;
        let last = self.values.len() - 1;
        match (self.reading, is_special) {
            (Reading::Escaped, false) => Err(ErrorCode::INVALID_OPTION_VALUE),
            (Reading::Plain, true) if byte == ESCAPE => Ok(Self {
                reading: Reading::Escaped,
                ..self
            }),
            (Reading::Plain, true) => {
                self.values.push(Vec::new());
                Ok(self)
            }
            _ => {
                self.values[last].push(byte);
                Ok(Self {
                    reading: Reading::Plain,
                    ..self
                })
            }
        }
    }
}

pub fn option_values(text: &[u8], separator: u8) -> Result<Vec<Bytes>, ErrorCode> {
    let start = OptionValues {
        values: vec![Vec::new()],
        reading: Reading::Plain,
    };
    let read = text
        .iter()
        .try_fold(start, |values, byte| values.take(*byte, separator))?;
    match read.reading {
        Reading::Escaped => Err(ErrorCode::INVALID_OPTION_VALUE),
        Reading::Plain => Ok(read.values.into_iter().map(Bytes::from).collect()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn option_values_are_separated_and_unescaped() {
        let read = |text: &str| option_values(text.as_bytes(), b':');
        assert_eq!(read("").unwrap(), [""]);
        assert_eq!(read("a").unwrap(), ["a"]);
        assert_eq!(read("abcde:fghi:").unwrap(), ["abcde", "fghi", ""]);
        assert_eq!(read(r"\\\\\:\\:\:").unwrap(), [r"\\:\", ":"]);
        [r"a\", r"\a", r"a:\b"].into_iter().for_each(|text| {
            assert_eq!(read(text), Err(ErrorCode::INVALID_OPTION_VALUE));
        });
    }

    #[test]
    fn newer_or_built_in_libraries_replace_others() {
        let library = |protocol, origin| Library {
            protocol: Protocol(protocol),
            origin,
        };
        let held = library(0x0fdb_00b0_7301_0000, Origin::Loaded);
        let cases = [
            (0x0fdb_00b0_7301_0001, Origin::Loaded, true),
            (0x0fdb_00b0_7301_0000, Origin::Loaded, false),
            (0x0fdb_00b0_7301_0000, Origin::BuiltIn, true),
            (0x0fdb_00b0_7200_0000, Origin::Loaded, true),
        ];
        cases.into_iter().for_each(|(protocol, origin, replaces)| {
            assert_eq!(library(protocol, origin).replaces(&held), replaces);
        });
    }
}
