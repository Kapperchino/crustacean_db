use anyhow::{Context, Error, Result, anyhow};
use bytes::{Buf, Bytes, BytesMut};
use tokio_util::codec::Decoder;
use xxhash_rust::xxh3::xxh3_64;

use crate::{
    builder::Builder,
    identity::Identified,
    message::Message,
    uid::Uid,
    value::{Alone, Member},
};

const INITIAL_CAPACITY: usize = 256;

pub fn encode<M: Identified + Member>(message: &M) -> Builder {
    let mut builder = Builder::with_capacity(INITIAL_CAPACITY);
    let root = Alone(message).place(&mut builder);
    builder.root(M::IDENTIFIER, root);
    builder
}

pub fn decode<M: Identified + Member>(bytes: Bytes) -> Result<M> {
    let message = Message::from(bytes);
    let identifier = message.count(4)? as u32;
    let mut fields = message.table(message.follow(0)?)?;
    Some(M::load(&mut fields)?)
        .filter(|_| identifier == M::IDENTIFIER)
        .with_context(|| format!("read message {identifier}, expected {}", M::IDENTIFIER))
}

pub fn packet<M: Identified + Member>(token: Uid, message: &M) -> Bytes {
    let mut builder = encode(message);
    builder.push(&token.to_bytes());
    let [len, checksum] = [builder.written().len() as u64, xxh3_64(builder.written())];
    builder.push(&checksum.to_le_bytes());
    builder.push(&(len as u32).to_le_bytes());
    builder.finish()
}

#[derive(Clone, Debug)]
pub struct Packet {
    pub token: Uid,
    pub payload: Bytes,
}

impl Packet {
    pub fn decode<M: Identified + Member>(self) -> Result<M> {
        decode(self.payload)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PacketDecoder;

struct Header {
    len: usize,
    checksum: u64,
}

impl Header {
    const LEN: usize = 12;
    const LIMIT: usize = 100 << 20;

    fn parse(bytes: &[u8]) -> Result<Option<Self>> {
        bytes
            .first_chunk::<{ Self::LEN }>()
            .map(|header| {
                let field = |index: usize| header[index];
                let len = u32::from_le_bytes(std::array::from_fn(field)) as usize;
                Some(Self {
                    len,
                    checksum: u64::from_le_bytes(std::array::from_fn(|index| field(4 + index))),
                })
                .filter(|header| (Uid::SIZE..=Self::LIMIT).contains(&header.len))
                .ok_or_else(|| anyhow!("a packet claims {len} bytes"))
            })
            .transpose()
    }

    fn open(&self, mut body: BytesMut) -> Result<Packet> {
        let checksum = xxh3_64(&body);
        let token = body
            .first_chunk()
            .copied()
            .map(Uid::from_bytes)
            .filter(|_| checksum == self.checksum)
            .context("a packet does not match its checksum")?;
        body.advance(Uid::SIZE);
        Ok(Packet {
            token,
            payload: body.freeze(),
        })
    }
}

impl Decoder for PacketDecoder {
    type Item = Packet;
    type Error = Error;

    fn decode(&mut self, buffer: &mut BytesMut) -> Result<Option<Packet>> {
        let complete =
            Header::parse(buffer)?.filter(|header| buffer.len() >= Header::LEN + header.len);
        complete
            .map(|header| {
                buffer.advance(Header::LEN);
                header.open(buffer.split_to(header.len))
            })
            .transpose()
    }
}
