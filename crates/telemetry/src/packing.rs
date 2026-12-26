use bytes::Bytes;

pub trait Packable {
    fn pack(&self, packet: &mut Vec<u8>);
}

macro_rules! numbers {
    ($($kind:ty => $marker:literal),*) => {
        $(impl Packable for $kind {
            fn pack(&self, packet: &mut Vec<u8>) {
                packet.push($marker);
                packet.extend(self.to_be_bytes());
            }
        })*
    };
}

numbers!(f64 => 0xcb, u8 => 0xcc, u32 => 0xce, u64 => 0xcf, i64 => 0xd3);

impl Packable for bool {
    fn pack(&self, packet: &mut Vec<u8>) {
        packet.push(match self {
            true => 0xc3,
            false => 0xc2,
        });
    }
}

impl Packable for Bytes {
    fn pack(&self, packet: &mut Vec<u8>) {
        let length = (self.len() as u32).to_be_bytes();
        match self.len() {
            0..=31 => packet.push(0xa0 | length[3]),
            32..=0xff => packet.extend([0xd9, length[3]]),
            0x100..=0xffff => packet.extend([0xda, length[2], length[3]]),
            _ => packet.extend([&[0xdb], &length[..]].concat()),
        }
        packet.extend_from_slice(self);
    }
}

impl<T: Packable> Packable for [T] {
    fn pack(&self, packet: &mut Vec<u8>) {
        let length = (self.len() as u32).to_be_bytes();
        match self.len() {
            0..=15 => packet.push(0x90 | length[3]),
            16..=0xffff => packet.extend([0xdc, length[2], length[3]]),
            _ => packet.extend([&[0xdd], &length[..]].concat()),
        }
        self.iter().for_each(|item| item.pack(packet));
    }
}

pub fn extension(kind: u8, content: &(impl Packable + ?Sized)) -> Vec<u8> {
    let mut packed = Vec::new();
    content.pack(&mut packed);
    let length = (packed.len() as u32).to_be_bytes();
    [&[0xc9], &length[..], &[kind], &packed].concat()
}
