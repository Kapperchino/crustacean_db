use bytes::Bytes;
use crustacean_core::tag::Tag;
use crustacean_runtime::fault::Fault;

const COUNT_AT: usize = 8;
const TAGS_AT: usize = 10;

pub struct Message<'a> {
    pub start: usize,
    pub frame: &'a [u8],
}

impl<'a> Message<'a> {
    pub const PREFIX_BYTES: usize = 4;

    fn at(bytes: &'a [u8], start: usize) -> Option<Self> {
        let rest = bytes.get(start..)?;
        let payload =
            u32::from_le_bytes(*rest.first_chunk::<{ Message::PREFIX_BYTES }>()?) as usize;
        let message = Self {
            start,
            frame: rest.get(..Self::PREFIX_BYTES + payload)?,
        };
        message.tag_bytes()?;
        Some(message)
    }

    fn tag_bytes(&self) -> Option<&'a [u8]> {
        let count = u16::from_le_bytes(*self.frame.get(COUNT_AT..)?.first_chunk()?);
        self.frame
            .get(TAGS_AT..TAGS_AT + usize::from(count) * Tag::ENCODED_SIZE)
    }

    fn end(&self) -> usize {
        self.start + self.frame.len()
    }

    pub fn payload_length(&self) -> usize {
        self.frame.len() - Self::PREFIX_BYTES
    }

    pub fn tags(&self) -> impl Iterator<Item = Tag> + use<'a> {
        self.tag_bytes()
            .unwrap_or_default()
            .as_chunks::<{ Tag::ENCODED_SIZE }>()
            .0
            .iter()
            .map(|encoded| Tag::from(*encoded))
    }
}

#[derive(Clone, Debug)]
pub struct Packet(Bytes);

impl TryFrom<Bytes> for Packet {
    type Error = Fault;

    fn try_from(bytes: Bytes) -> Result<Self, Fault> {
        let packet = Self(bytes);
        let framed = packet.messages().last().map_or(0, |message| message.end());
        (framed == packet.0.len())
            .then_some(packet)
            .ok_or_else(|| Fault::violated("messages fill their packet exactly"))
    }
}

impl Packet {
    pub fn bytes(&self) -> &Bytes {
        &self.0
    }

    pub fn messages(&self) -> impl Iterator<Item = Message<'_>> {
        std::iter::successors(Message::at(&self.0, 0), |message| {
            Message::at(&self.0, message.end())
        })
    }
}
