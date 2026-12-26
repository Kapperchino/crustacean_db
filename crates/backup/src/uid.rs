use std::fmt::{Display, Formatter, Result};

use bytes::Bytes;
use crustacean_runtime::{event::Value, fault::Fault};

use crate::{
    file::schema::Stored,
    wire::{Reader, Writer},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(C)]
pub struct Uid(pub [u64; 2]);

impl Uid {
    const DIGITS: usize = 32;

    pub fn parse(text: &[u8]) -> Option<Self> {
        let digits = std::str::from_utf8(text).ok()?;
        let is_id = text.len() == Self::DIGITS && text.iter().all(u8::is_ascii_hexdigit);
        let halves = is_id.then(|| digits.split_at(Self::DIGITS / 2))?;
        let half = |digits| u64::from_str_radix(digits, 16).ok();
        Some(Self([half(halves.0)?, half(halves.1)?]))
    }

    pub fn read(reader: &mut Reader) -> std::result::Result<Self, Fault> {
        Ok(Self([reader.u64()?, reader.u64()?]))
    }

    pub fn bytes(self) -> Bytes {
        self.write(Writer::default()).finish()
    }

    pub fn is_valid(self) -> bool {
        self != Self::default()
    }

    pub fn write(self, writer: Writer) -> Writer {
        self.0.into_iter().fold(writer, Writer::u64)
    }
}

impl Display for Uid {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Result {
        write!(formatter, "{:016x}{:016x}", self.0[0], self.0[1])
    }
}

impl From<Uid> for Value {
    fn from(uid: Uid) -> Self {
        Self::from(format!("{:016x}", uid.0[0]))
    }
}

impl Stored for Uid {
    fn packed(&self) -> Bytes {
        self.bytes().packed()
    }

    fn unpacked(value: &Bytes) -> std::result::Result<Self, Fault> {
        Self::read(&mut Reader::new(&Bytes::unpacked(value)?))
    }
}
