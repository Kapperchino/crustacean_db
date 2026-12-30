use anyhow::{Result, bail};
use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::{
    builder::{Builder, Position},
    message::Message,
    streaming::Streamed,
    value::Value,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplicationPolicy {
    Unset,
    One,
    Across {
        count: i32,
        attribute: Bytes,
        each: Box<Self>,
    },
    All(Vec<Self>),
}

fn write_text(encoded: &mut BytesMut, text: &'static [u8]) {
    Bytes::from_static(text).write(encoded);
}

impl ReplicationPolicy {
    const PRESENT: u8 = 1;

    fn write_present(&self, encoded: &mut BytesMut) {
        match self {
            Self::Unset => write_text(encoded, b"None"),
            Self::One => write_text(encoded, b"One"),
            Self::Across {
                count,
                attribute,
                each,
            } => {
                write_text(encoded, b"Across");
                attribute.write(encoded);
                encoded.put_i32_le(*count);
                each.write_present(encoded);
            }
            Self::All(policies) => {
                write_text(encoded, b"And");
                encoded.put_u32_le(policies.len() as u32);
                policies
                    .iter()
                    .for_each(|policy| policy.write_present(encoded));
            }
        }
    }

    pub fn read_present(encoded: &mut Bytes) -> Result<Self> {
        Ok(match Bytes::read(encoded)?.as_ref() {
            b"None" => Self::Unset,
            b"One" => Self::One,
            b"Across" => {
                let attribute = Bytes::read(encoded)?;
                Self::Across {
                    count: encoded.try_get_i32_le()?,
                    attribute,
                    each: Box::new(Self::read_present(encoded)?),
                }
            }
            b"And" => (0..encoded.try_get_u32_le()?)
                .map(|_| Self::read_present(encoded))
                .collect::<Result<_>>()
                .map(Self::All)?,
            name => bail!("unknown replication policy {}", name.escape_ascii()),
        })
    }

    fn encoded(&self) -> BytesMut {
        let mut encoded = BytesMut::new();
        match self {
            Self::Unset => encoded.put_u8(0),
            policy => {
                encoded.put_u8(Self::PRESENT);
                policy.write_present(&mut encoded);
            }
        }
        encoded
    }
}

impl Streamed for ReplicationPolicy {
    fn write(&self, output: &mut BytesMut) {
        output.extend_from_slice(&self.encoded());
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        match input.try_get_u8()? {
            0 => Ok(Self::Unset),
            _ => Self::read_present(input),
        }
    }
}

impl Value for ReplicationPolicy {
    fn place(&self, builder: &mut Builder) -> Position {
        let encoded = self.encoded();
        builder.blob(encoded.len(), |out| out.copy_from_slice(&encoded))
    }

    fn fetch(message: &Message, at: usize) -> Result<Self> {
        Self::parse(message.blob(at)?)
    }
}
