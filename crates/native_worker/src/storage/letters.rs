use bytes::Bytes;
use crustacean_backup::change::{Change, Decoded, Kind};
use crustacean_core::{atomic::AtomicOp, key::KeyRange, mutation::Mutation};
use crustacean_log_cursor::{message::Message, reader::Protocol};
use crustacean_runtime::{event::Event, fault::Fault, host::Host};
use crustacean_storage_server::updater;

use crate::log::keeper::Sheet;

use super::ledger::Count;

const FIXED_BYTES: usize = 12;
const ABSENT_BYTES: usize = 1;
const CHECKSUM_BYTES: usize = 4;
const INDEX_BYTES: usize = 2;
const PRIVATE: &[u8] = b"\xff\xff";
const LAST_EPOCH_END: &[u8] = b"\xff\xff/globals/lastEpochEnd";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Letter {
    pub change: Change,
    pub bytes: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Contents {
    Protocol(Protocol),
    Span,
    Change(Letter),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Audience {
    Everyone,
    Server,
    EpochEnd,
}

impl Letter {
    pub fn clearing(range: &KeyRange) -> Self {
        Self::opened(Decoded {
            change: Change::clearing(range),
            seal: None,
            flaw: None,
        })
    }

    fn opened(decoded: Decoded) -> Self {
        let texts = decoded.change.first.len() + decoded.change.second.len();
        let index = decoded.seal.and_then(|seal| seal.index);
        let checksum = decoded.seal.map_or(0, |_| CHECKSUM_BYTES);
        let index = index.map_or(0, |_| INDEX_BYTES);
        let extras = 2 * ABSENT_BYTES + checksum + index;
        Self {
            bytes: (FIXED_BYTES + texts + extras) as i64,
            change: decoded.change,
        }
    }

    pub fn within(&self, range: &KeyRange) -> Option<Self> {
        let change = &self.change;
        match change.kind {
            Kind::CLEAR_RANGE => {
                let cleared = KeyRange::new(change.first.clone(), change.second.clone()).ok()?;
                let part = cleared.since(range.begin()).until(range.end());
                (!part.is_empty()).then(|| Self::clearing(&part))
            }
            _ => range.contains(&change.first).then(|| self.clone()),
        }
    }

    pub fn payload(&self) -> i64 {
        (self.change.first.len() + self.change.second.len()) as i64
    }

    pub fn audience(&self) -> Audience {
        match &self.change.first[..] {
            LAST_EPOCH_END => Audience::EpochEnd,
            key if key.starts_with(PRIVATE) => Audience::Server,
            _ => Audience::Everyone,
        }
    }

    pub fn order(&self) -> updater::Mutation<'_> {
        updater::Mutation {
            kind: match self.change.kind {
                Kind::SET => updater::Kind::Set,
                Kind::CLEAR_RANGE => updater::Kind::Clear,
                _ => updater::Kind::Other,
            },
            key: &self.change.first,
            value: &self.change.second,
        }
    }

    pub fn counted(&self) -> Option<Count> {
        match (self.change.kind, AtomicOp::coded(self.change.kind.0)) {
            (Kind::SET, _) => Some(Count::SetMutations),
            (Kind::CLEAR_RANGE, _) => Some(Count::ClearRangeMutations),
            (_, Some(_)) => Some(Count::AtomicMutations),
            (_, None) => None,
        }
    }

    pub fn mutation(&self) -> Result<Mutation, Fault> {
        let (first, second) = (self.change.first.clone(), self.change.second.clone());
        match (self.change.kind, AtomicOp::coded(self.change.kind.0)) {
            (Kind::SET, _) => Ok(Mutation::Set {
                key: first,
                value: second,
            }),
            (Kind::CLEAR_RANGE, _) => KeyRange::new(first, second)
                .map(Mutation::ClearRange)
                .map_err(|_| Fault::violated("a cleared range is ordered")),
            (_, Some(op)) => Ok(Mutation::Atomic {
                op,
                key: first,
                operand: second,
            }),
            (_, None) => Err(Fault::violated("a storage server knows every mutation")),
        }
    }
}

impl Contents {
    pub fn read(host: &impl Host, message: &Message<Sheet>) -> Result<Self, Fault> {
        let body = message.page().share(message.body());
        match body.first().copied().map(Kind) {
            Some(Kind::PROTOCOL) => protocol(&body).map(Self::Protocol),
            Some(Kind::SPAN | Kind::OPEN_TELEMETRY_SPAN) => Ok(Self::Span),
            Some(Kind::SEALED) => Err(Fault::violated("no mutation is encrypted")),
            _ => {
                let decoded = Decoded::try_from(&body)?;
                match decoded.flaw {
                    None => Ok(Self::Change(Letter::opened(decoded))),
                    Some(flaw) => {
                        host.report(Event::from(flaw));
                        Err(Fault::violated("a mutation fits its checksum"))
                    }
                }
            }
        }
    }
}

fn protocol(body: &Bytes) -> Result<Protocol, Fault> {
    let number = body[1..].first_chunk().copied();
    number
        .map(|number| Protocol(u64::from_le_bytes(number)))
        .ok_or_else(|| Fault::violated("a protocol message holds its version"))
}
