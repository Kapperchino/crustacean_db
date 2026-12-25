use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::error::ErrorCode;

pub fn successor(key: &[u8]) -> Bytes {
    key.iter().copied().chain([0]).collect()
}

pub fn prefixed(prefix: &Bytes, key: &Bytes) -> Bytes {
    match prefix.is_empty() {
        true => key.clone(),
        false => [prefix.as_ref(), key].concat().into(),
    }
}

#[derive(Deserialize)]
struct Endpoints {
    begin: Bytes,
    end: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Endpoints")]
pub struct KeyRange {
    begin: Bytes,
    end: Bytes,
}

impl TryFrom<Endpoints> for KeyRange {
    type Error = ErrorCode;

    fn try_from(endpoints: Endpoints) -> Result<Self, ErrorCode> {
        Self::new(endpoints.begin, endpoints.end)
    }
}

impl KeyRange {
    pub fn new(begin: Bytes, end: Bytes) -> Result<Self, ErrorCode> {
        (begin <= end)
            .then_some(Self { begin, end })
            .ok_or(ErrorCode::INVERTED_RANGE)
    }

    pub fn everything() -> Self {
        Self {
            begin: Bytes::new(),
            end: Bytes::from_static(b"\xff\xff\xff"),
        }
    }

    pub fn until_key(end: Bytes) -> Self {
        Self {
            begin: Bytes::new(),
            end,
        }
    }

    pub fn covering(first: Bytes, others: impl IntoIterator<Item = Bytes>) -> Self {
        others.into_iter().fold(
            Self {
                begin: first.clone(),
                end: first,
            },
            |covered, key| Self {
                begin: covered.begin.min(key.clone()),
                end: covered.end.max(key),
            },
        )
    }

    pub fn starting_with(prefix: Bytes) -> Self {
        let end = match prefix.iter().rposition(|byte| *byte != 0xff) {
            Some(last) => prefix[..last]
                .iter()
                .copied()
                .chain([prefix[last] + 1])
                .collect(),
            None => Self::everything().end,
        };
        Self { begin: prefix, end }
    }

    pub fn single(key: Bytes) -> Self {
        Self {
            end: successor(&key),
            begin: key,
        }
    }

    pub fn prefixed(&self, prefix: &Bytes) -> Self {
        Self {
            begin: prefixed(prefix, &self.begin),
            end: prefixed(prefix, &self.end),
        }
    }

    pub fn begin(&self) -> &Bytes {
        &self.begin
    }

    pub fn end(&self) -> &Bytes {
        &self.end
    }

    pub fn since(&self, key: &Bytes) -> Self {
        Self {
            begin: key.clamp(&self.begin, &self.end).clone(),
            end: self.end.clone(),
        }
    }

    pub fn until(&self, key: &Bytes) -> Self {
        Self {
            begin: self.begin.clone(),
            end: key.clamp(&self.begin, &self.end).clone(),
        }
    }

    pub fn contains(&self, key: &Bytes) -> bool {
        self.begin <= *key && *key < self.end
    }

    pub fn intersects(&self, other: &Self) -> bool {
        self.begin < other.end && other.begin < self.end
    }

    pub fn is_empty(&self) -> bool {
        self.begin == self.end
    }
}
