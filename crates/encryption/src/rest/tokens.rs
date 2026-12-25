use std::{collections::BTreeMap, fmt};

use bytes::Bytes;
use crustacean_runtime::fault::Fault;

use crate::{fault::OPERATION_FAILED, key::Redacted, rest::urls::trimmed};

const NAME_END: u8 = b'$';
const FILE_END: u8 = b',';

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TokenFile {
    pub name: Bytes,
    pub path: Bytes,
}

impl TokenFile {
    pub fn listed_in(details: &[u8]) -> impl Iterator<Item = Result<Self, Fault>> {
        let mut rest = details;
        std::iter::from_fn(move || {
            let (name, after) = cut(rest, NAME_END);
            let (path, after) = cut(after, FILE_END);
            rest = after;
            (!name.is_empty()).then(|| Self::new(name, path))
        })
    }

    fn new(name: &[u8], path: &[u8]) -> Result<Self, Fault> {
        match path.is_empty() {
            true => Err(OPERATION_FAILED),
            false => Ok(Self {
                name: Bytes::copy_from_slice(trimmed(name)),
                path: Bytes::copy_from_slice(trimmed(path)),
            }),
        }
    }
}

fn cut(text: &[u8], end: u8) -> (&[u8], &[u8]) {
    let length = text.iter().take_while(|byte| **byte != end).count();
    let (first, rest) = text.split_at(length);
    (first, rest.get(1..).unwrap_or_default())
}

#[derive(Clone, PartialEq)]
pub struct Token {
    pub value: Bytes,
    pub path: Bytes,
    pub read_at: f64,
}

impl fmt::Debug for Token {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Token")
            .field("value", &Redacted::from(&self.value[..]))
            .field("path", &self.path)
            .field("read_at", &self.read_at)
            .finish()
    }
}

pub type Tokens = BTreeMap<Bytes, Token>;
