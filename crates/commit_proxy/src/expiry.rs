use std::collections::HashMap;

use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::fault::Fault;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IdempotencyKey {
    pub version: Version,
    pub batch: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Notice {
    Expired,
    Expected(u32),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Keep,
    Clear,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Count {
    Unexpected { expired: u32 },
    Expected { expired: u32, expected: u32 },
}

impl Count {
    fn with(self, notice: Notice) -> Result<Self, ErrorCode> {
        match (self, notice) {
            (Self::Unexpected { expired }, Notice::Expired) => Ok(Self::Unexpected {
                expired: expired + 1,
            }),
            (Self::Expected { expired, expected }, Notice::Expired) if expired < expected => {
                Ok(Self::Expected {
                    expired: expired + 1,
                    expected,
                })
            }
            (Self::Unexpected { expired }, Notice::Expected(expected)) => {
                Ok(Self::Expected { expired, expected })
            }
            (Self::Expected { .. }, Notice::Expired | Notice::Expected(_)) => {
                Err(Fault::violated("no more replies expire than were sent").code)
            }
        }
    }

    fn verdict(self) -> Verdict {
        match self {
            Self::Expected { expired, expected } if expired == expected => Verdict::Clear,
            Self::Unexpected { .. } | Self::Expected { .. } => Verdict::Keep,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Entry {
    received_at: i64,
    count: Count,
}

#[derive(Default)]
pub struct Expiry {
    entries: HashMap<IdempotencyKey, Entry>,
}

impl Expiry {
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn receive(
        &mut self,
        key: IdempotencyKey,
        notice: Notice,
        now: f64,
    ) -> Result<Verdict, ErrorCode> {
        let known = self.entries.get(&key).copied();
        let new = Entry {
            received_at: now as i64,
            count: Count::Unexpected { expired: 0 },
        };
        let current = known.unwrap_or(new);
        let count = current.count.with(notice)?;
        let entry = Entry { count, ..current };
        let verdict = known.map_or(Verdict::Keep, |_| count.verdict());
        match verdict {
            Verdict::Keep => self.entries.insert(key, entry),
            Verdict::Clear => self.entries.remove(&key),
        };
        Ok(verdict)
    }

    pub fn purge(&mut self, before: i64) {
        self.entries.retain(|_, entry| entry.received_at >= before);
    }
}
