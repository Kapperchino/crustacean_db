use std::{
    ffi::CString,
    fmt::{Display, Formatter, Result},
};

use bytes::Bytes;
use crustacean_core::chained::Scatter;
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
        let digits = text.split(|byte| *byte == 0).next()?;
        let digits = CString::new(digits).ok()?;
        let mut halves = [0_u64; 2];
        let [first, second] = &mut halves;
        let (first, second): (*mut u64, *mut u64) = (first, second);
        let found =
            unsafe { libc::sscanf(digits.as_ptr(), c"%16llx%16llx".as_ptr(), first, second) };
        (text.len() == Self::DIGITS && found == 2).then_some(Self(halves))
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

impl Scatter for Uid {
    fn scatter(&self) -> u64 {
        self.0[0]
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
