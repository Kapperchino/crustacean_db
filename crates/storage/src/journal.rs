use std::{ops::ControlFlow, rc::Rc};

use bytes::Bytes;

use crate::{
    location::Location,
    log::Log,
    record::{Header, Kind, Record, Sealing},
    table::Change,
    vault::Vault,
};
use crustacean_runtime::{fault::Fault, promise::Promised};

const WRITTEN: u8 = 1;
const PREFIX: usize = size_of::<u16>();

pub const RECORD_OVERHEAD: i64 = Header::BYTES as i64 + 1;

pub struct Filler {
    pub header: Header,
    pub bytes: usize,
}

pub enum Arrival {
    Record(Record),
    Filler(Filler),
}

pub struct Ending {
    pub header: Option<Header>,
    pub read: usize,
    pub missing: usize,
}

struct Prefix {
    read: usize,
    envelope: usize,
}

pub type Reading = ControlFlow<Ending, Arrival>;

pub struct Journal {
    log: Rc<dyn Log>,
    vault: Option<Rc<dyn Vault>>,
}

impl Journal {
    pub fn new(log: Rc<dyn Log>, vault: Option<Rc<dyn Vault>>) -> Self {
        Self { log, vault }
    }

    pub fn vault(&self) -> Option<Rc<dyn Vault>> {
        self.vault.clone()
    }

    pub fn next_read(&self) -> Location {
        self.log.next_read()
    }

    pub fn pop(&self, to: Location) {
        self.log.pop(to);
    }

    pub fn commit(&self) -> Promised<()> {
        self.log.clone().commit()
    }

    pub fn commit_overhead(&self) -> i64 {
        self.log.commit_overhead() as i64
    }

    pub fn fill(&self, bytes: usize) {
        self.log.push(&vec![0; bytes]);
    }

    pub fn mark(&self, kind: Kind) -> Location {
        self.write(kind, &[], &[])
    }

    pub fn write_change(&self, change: &Change) -> Location {
        match change {
            Change::Set { key, value } => self.write(Kind::Set, key, value),
            Change::Clear(range) => self.write(Kind::Clear, range.begin(), range.end()),
            Change::ClearToEnd { from } => self.write(Kind::ClearToEnd, from, &[]),
        }
    }

    pub fn write(&self, kind: Kind, first: &[u8], second: &[u8]) -> Location {
        match self.vault.as_ref().filter(|_| !kind.is_mark()) {
            None => {
                let header = Header::new(kind, Sealing::Plain, first, second);
                self.log.push(&header.to_bytes());
                self.log.push(first);
                self.log.push(second);
            }
            Some(vault) => {
                let header = Header::new(kind, Sealing::Sealed, first, second);
                let envelope = vault.seal(&[first, second].concat());
                self.log.push(&header.to_bytes());
                self.log.push(&(envelope.header.len() as u16).to_le_bytes());
                self.log.push(&envelope.header);
                self.log.push(&envelope.contents);
            }
        }
        self.log.push(&[WRITTEN])
    }

    pub async fn read(&self) -> Result<Reading, Fault> {
        let start = self.log.clone().read_next(Header::BYTES).await?;
        let header = Header::zero_filled(&start)?;
        match start.len() {
            Header::BYTES => self.read_after(header).await,
            0 => Ok(Reading::Break(Ending {
                header: None,
                read: 0,
                missing: 0,
            })),
            read => {
                let prefix = match header.sealing() {
                    Sealing::Plain => 0,
                    Sealing::Sealed => PREFIX,
                };
                Ok(Reading::Break(Ending {
                    header: None,
                    read,
                    missing: Header::BYTES - read + prefix + header.payload() + 1,
                }))
            }
        }
    }

    async fn read_after(&self, header: Header) -> Result<Reading, Fault> {
        let expected = match self.vault {
            None => Sealing::Plain,
            Some(_) => Sealing::Sealed,
        };
        Some(())
            .filter(|()| header.sealing() == expected || header.kind().is_ok_and(Kind::is_mark))
            .ok_or_else(|| {
                Fault::violated("only stores with keys hold encrypted records, and only those")
            })?;
        let prefix = match header.sealing() {
            Sealing::Plain => Prefix {
                read: PREFIX,
                envelope: 0,
            },
            Sealing::Sealed => self.read_prefix().await?,
        };
        match PREFIX - prefix.read {
            0 => self.read_body(header, prefix.envelope).await,
            missing => Ok(Reading::Break(Ending {
                header: Some(header),
                read: prefix.read,
                missing: missing + prefix.envelope + header.payload() + 1,
            })),
        }
    }

    async fn read_prefix(&self) -> Result<Prefix, Fault> {
        let start = self.log.clone().read_next(PREFIX).await?;
        let bytes = std::array::from_fn(|at| start.get(at).copied().unwrap_or_default());
        Ok(Prefix {
            read: start.len(),
            envelope: usize::from(u16::from_le_bytes(bytes)),
        })
    }

    async fn read_body(&self, header: Header, envelope: usize) -> Result<Reading, Fault> {
        let expected = envelope + header.payload() + 1;
        let body = Bytes::from(self.log.clone().read_next(expected).await?);
        match (expected - body.len(), body.last()) {
            (0, Some(0)) => Ok(Reading::Continue(Arrival::Filler(Filler {
                header,
                bytes: body.len(),
            }))),
            (0, _) => {
                let payload = self.unseal(header, body, envelope).await?;
                header
                    .divide(payload)
                    .map(|record| Reading::Continue(Arrival::Record(record)))
            }
            (missing, _) => Ok(Reading::Break(Ending {
                header: Some(header),
                read: body.len(),
                missing,
            })),
        }
    }

    async fn unseal(&self, header: Header, body: Bytes, envelope: usize) -> Result<Bytes, Fault> {
        let contents = body.slice(envelope..envelope + header.payload());
        match (header.sealing(), &self.vault) {
            (Sealing::Sealed, Some(vault)) => vault
                .open(&body[..envelope], &contents)
                .await
                .map(Bytes::from),
            (Sealing::Plain, _) | (Sealing::Sealed, None) => Ok(contents),
        }
    }
}
