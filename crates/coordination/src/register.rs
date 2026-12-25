use bytes::Bytes;
use crustacean_runtime::{fault::Fault, host::Host};

use crate::{
    codec::{Coded, Document, ProtocolVersion},
    generation::Generation,
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Register {
    pub promised: Generation,
    pub written: Generation,
    pub value: Option<Bytes>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Promise {
    Raised(Register),
    Unchanged(Register),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decision {
    Accepted(Register),
    Refused(Register),
}

impl Register {
    pub fn stored(contents: Option<Bytes>, host: &impl Host) -> Result<Self, Fault> {
        contents.map_or_else(
            || Ok(Self::default()),
            |contents| Self::decoded(Document::open(contents, host)?.body),
        )
    }

    pub fn document(&self) -> Bytes {
        Document::containing(ProtocolVersion::REGISTER, self)
    }

    pub fn newest(&self) -> Generation {
        self.promised.max(self.written)
    }

    pub fn promise(self, generation: Generation) -> Promise {
        match self.promised < generation {
            true => Promise::Raised(Self {
                promised: generation,
                ..self
            }),
            false => Promise::Unchanged(self),
        }
    }

    pub fn accept(self, generation: Generation, value: Bytes) -> Decision {
        match self.promised <= generation && self.written < generation {
            true => Decision::Accepted(Self {
                promised: self.promised,
                written: generation,
                value: Some(value),
            }),
            false => Decision::Refused(self),
        }
    }
}

impl Coded for Register {
    fn write(&self, output: &mut Vec<u8>) {
        self.promised.write(output);
        self.written.write(output);
        self.value.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            promised: Generation::read(input)?,
            written: Generation::read(input)?,
            value: Option::read(input)?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot(pub Register);

impl Coded for Snapshot {
    fn write(&self, output: &mut Vec<u8>) {
        self.0.value.write(output);
        self.0.written.write(output);
        self.0.promised.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        let value = Option::read(input)?;
        let written = Generation::read(input)?;
        let promised = Generation::read(input)?;
        Ok(Self(Register {
            promised,
            written,
            value,
        }))
    }
}
