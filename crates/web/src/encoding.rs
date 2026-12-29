use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use md5::{Digest, Md5};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dialect {
    Plain,
    Path,
    Parameter,
}

impl Dialect {
    fn keeps(self, letter: u8) -> bool {
        letter.is_ascii_alphanumeric()
            || match self {
                Self::Plain => b"?/-_.,:".contains(&letter),
                Self::Path => b"/-_.~".contains(&letter),
                Self::Parameter => b"-_.~".contains(&letter),
            }
    }

    pub fn encode(self, text: &str) -> String {
        text.bytes()
            .fold(String::with_capacity(text.len()), |mut encoded, letter| {
                match self.keeps(letter) {
                    true => encoded.push(letter.into()),
                    false => encoded.push_str(&format!("%{letter:02X}")),
                }
                encoded
            })
    }
}

pub fn base64(contents: impl AsRef<[u8]>) -> String {
    STANDARD.encode(contents)
}

pub fn checksum(content: &[u8]) -> Bytes {
    base64(Md5::digest(content)).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn letters_outside_a_dialect_are_escaped() {
        let text = "/a b~c?d,e:f%é";
        assert_eq!(Dialect::Plain.encode(text), "/a%20b%7Ec?d,e:f%25%C3%A9");
        assert_eq!(Dialect::Path.encode(text), "/a%20b~c%3Fd%2Ce%3Af%25%C3%A9");
        assert_eq!(
            Dialect::Parameter.encode(text),
            "%2Fa%20b~c%3Fd%2Ce%3Af%25%C3%A9"
        );
    }

    #[test]
    fn checksums_are_md5_in_base64() {
        assert_eq!(checksum(b""), "1B2M2Y8AsgTpgAmY7PhCfg==");
        assert_eq!(checksum(b"hello"), "XUFAKrxLKna5cZ2REBfFkg==");
    }
}
