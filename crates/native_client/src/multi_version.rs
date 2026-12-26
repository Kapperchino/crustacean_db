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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EnvironmentNumber {
    Whole(i64),
    Followed,
    Unreadable,
}

impl From<&[u8]> for EnvironmentNumber {
    fn from(text: &[u8]) -> Self {
        let is_blank = |byte: &&u8| matches!(byte, b' ' | b'\t'..=b'\r');
        let blanks = text.iter().take_while(is_blank).count();
        let signs = text[blanks..]
            .iter()
            .take(1)
            .filter(|byte| matches!(byte, b'+' | b'-'))
            .count();
        let digits = text[blanks + signs..]
            .iter()
            .take_while(|byte| byte.is_ascii_digit())
            .count();
        let end = blanks + signs + digits;
        let number = std::str::from_utf8(&text[blanks..end])
            .ok()
            .and_then(|number| number.parse().ok());
        match (number, end == text.len()) {
            (None, _) => Self::Unreadable,
            (Some(_), false) => Self::Followed,
            (Some(number), true) => Self::Whole(number),
        }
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
    fn environment_numbers_are_whole_after_blanks() {
        let read = |text: &str| EnvironmentNumber::from(text.as_bytes());
        assert_eq!(read(" \t42"), EnvironmentNumber::Whole(42));
        assert_eq!(read("+7"), EnvironmentNumber::Whole(7));
        assert_eq!(
            read("-9223372036854775808"),
            EnvironmentNumber::Whole(i64::MIN)
        );
        ["1 ", "0x10", "3.5"]
            .into_iter()
            .for_each(|text| assert_eq!(read(text), EnvironmentNumber::Followed));
        [
            "",
            " ",
            "+",
            "- 1",
            "a",
            "9223372036854775808",
            "9223372036854775808 ",
        ]
        .into_iter()
        .for_each(|text| assert_eq!(read(text), EnvironmentNumber::Unreadable));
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
