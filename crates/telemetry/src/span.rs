use bytes::Bytes;

use crate::packing::Packable;

const FIELDS: u8 = 12;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct Context {
    pub trace: [u64; 2],
    pub span: u64,
}

impl Packable for Context {
    fn pack(&self, packet: &mut Vec<u8>) {
        let Self {
            trace: [high, low],
            span,
        } = self;
        [high, low, span]
            .into_iter()
            .for_each(|part| part.pack(packet));
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attribute {
    pub key: Bytes,
    pub value: Bytes,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Attributes(pub Vec<Attribute>);

impl Packable for Attributes {
    fn pack(&self, packet: &mut Vec<u8>) {
        let Self(attributes) = self;
        let length = (attributes.len() as u32).to_be_bytes();
        match attributes.len() {
            0..=15 => packet.push(0x80 | length[3]),
            16..=0xffff => packet.extend([0xde, length[2], length[3]]),
            _ => packet.extend([&[0xdf], &length[..]].concat()),
        }
        for Attribute { key, value } in attributes {
            key.pack(packet);
            value.pack(packet);
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Moment {
    pub name: Bytes,
    pub time: f64,
    pub attributes: Attributes,
}

impl Packable for Moment {
    fn pack(&self, packet: &mut Vec<u8>) {
        self.name.pack(packet);
        self.time.pack(packet);
        self.attributes.pack(packet);
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Span {
    pub context: Context,
    pub parent: u64,
    pub name: Bytes,
    pub begin: f64,
    pub end: f64,
    pub kind: u8,
    pub status: u8,
    pub links: Vec<Context>,
    pub moments: Vec<Moment>,
    pub attributes: Attributes,
}

impl Packable for Span {
    fn pack(&self, packet: &mut Vec<u8>) {
        packet.push(0x90 | FIELDS);
        self.context.pack(packet);
        self.parent.pack(packet);
        self.name.pack(packet);
        self.begin.pack(packet);
        self.end.pack(packet);
        self.kind.pack(packet);
        self.status.pack(packet);
        self.links[..].pack(packet);
        self.moments[..].pack(packet);
        self.attributes.pack(packet);
    }
}
