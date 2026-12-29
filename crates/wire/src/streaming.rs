use std::net::IpAddr;

use anyhow::{Context, Result};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use crustacean_core::{tag::Locality, version::Version};

use crate::{domain::Flag, uid::Uid};

pub trait Streamed: Sized {
    fn write(&self, output: &mut BytesMut);

    fn read(input: &mut Bytes) -> Result<Self>;

    fn streamed(&self) -> Bytes {
        let mut output = BytesMut::new();
        self.write(&mut output);
        output.freeze()
    }

    fn parse(mut input: Bytes) -> Result<Self> {
        let value = Self::read(&mut input)?;
        Some(value)
            .filter(|_| input.is_empty())
            .with_context(|| format!("{} bytes follow the value", input.len()))
    }
}

pub fn take<const N: usize>(input: &mut Bytes) -> Result<[u8; N]> {
    let taken = input
        .first_chunk()
        .copied()
        .context("the stream ends inside a value")?;
    input.advance(N);
    Ok(taken)
}

#[macro_export]
macro_rules! streamed_inline {
    ($kind:ty, $pack:expr, $unpack:expr) => {
        impl $crate::streaming::Streamed for $kind {
            fn write(&self, output: &mut bytes::BytesMut) {
                output.extend_from_slice(&$pack(*self));
            }

            fn read(input: &mut bytes::Bytes) -> anyhow::Result<Self> {
                $crate::streaming::take(input).and_then($unpack)
            }
        }
    };
}

macro_rules! numbers {
    ($($kind:ty)*) => {
        $(streamed_inline!($kind, <$kind>::to_le_bytes, |bytes| {
            Ok(<$kind>::from_le_bytes(bytes))
        });)*
    };
}

numbers!(u8 u16 u32 u64 i8 i16 i32 i64 f64);

streamed_inline!(Uid, Uid::to_bytes, |bytes| Ok(Uid::from_bytes(bytes)));

streamed_inline!(
    Version,
    |version: Version| version.0.to_le_bytes(),
    |bytes| Ok(Version(i64::from_le_bytes(bytes)))
);

streamed_inline!(
    Locality,
    |locality: Locality| locality.0.to_le_bytes(),
    |bytes| Ok(Locality(i8::from_le_bytes(bytes)))
);

streamed_inline!(Flag, Flag::to_byte, |byte| Ok(Flag::from_byte(byte)));

impl Streamed for Bytes {
    fn write(&self, output: &mut BytesMut) {
        output.put_u32_le(self.len() as u32);
        output.extend_from_slice(self);
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        let len = u32::read(input)? as usize;
        Some(len)
            .filter(|len| *len <= input.len())
            .map(|len| input.split_to(len))
            .context("the stream ends inside a string")
    }
}

impl<T: Streamed> Streamed for Vec<T> {
    fn write(&self, output: &mut BytesMut) {
        output.put_u32_le(self.len() as u32);
        self.iter().for_each(|value| value.write(output));
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        (0..u32::read(input)?).map(|_| T::read(input)).collect()
    }
}

impl<T: Streamed> Streamed for Option<T> {
    fn write(&self, output: &mut BytesMut) {
        Flag::raised_by(self.as_ref()).write(output);
        self.iter().for_each(|value| value.write(output));
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        match Flag::read(input)? {
            Flag::Off => Ok(None),
            Flag::On => T::read(input).map(Some),
        }
    }
}

impl Streamed for IpAddr {
    fn write(&self, output: &mut BytesMut) {
        match self {
            Self::V4(address) => {
                Flag::Off.write(output);
                u32::from(*address).write(output);
            }
            Self::V6(address) => {
                Flag::On.write(output);
                output.extend_from_slice(&address.octets());
            }
        }
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        match Flag::read(input)? {
            Flag::Off => u32::read(input).map(|bits| Self::V4(bits.into())),
            Flag::On => take::<16>(input).map(|octets| Self::V6(octets.into())),
        }
    }
}
