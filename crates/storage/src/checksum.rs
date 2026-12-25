const SEEDS: [u32; 2] = [0x1234_5678, 0xbeef_abcd];
const CRC_SEED: u32 = 0xfdbe_efdb;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Checksum {
    Lookup3,
    Crc32c,
    Xxh3,
}

impl Checksum {
    pub fn code(self) -> u16 {
        match self {
            Self::Lookup3 => 0,
            Self::Crc32c => 1,
            Self::Xxh3 => 2,
        }
    }

    pub fn from_code(code: u16) -> Option<Self> {
        [Self::Lookup3, Self::Crc32c, Self::Xxh3]
            .into_iter()
            .find(|checksum| checksum.code() == code)
    }
}

pub fn crc32c(bytes: &[u8]) -> u32 {
    crc32c::crc32c_append(CRC_SEED, bytes)
}

pub fn xxh3(bytes: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64(bytes)
}

#[derive(Clone, Copy)]
struct Lanes {
    a: u32,
    b: u32,
    c: u32,
}

impl Lanes {
    fn seeded(length: usize, primary: u32, secondary: u32) -> Self {
        let start = 0xdead_beef_u32
            .wrapping_add(length as u32)
            .wrapping_add(primary);
        Self {
            a: start,
            b: start,
            c: start.wrapping_add(secondary),
        }
    }

    fn absorb_all(self, blocks: &[[u8; 12]]) -> Self {
        blocks
            .iter()
            .fold(self, |lanes, block| lanes.absorb(block).mixed())
    }

    fn absorb(self, block: &[u8; 12]) -> Self {
        let word = |at: usize| {
            u32::from_le_bytes([block[at], block[at + 1], block[at + 2], block[at + 3]])
        };
        Self {
            a: self.a.wrapping_add(word(0)),
            b: self.b.wrapping_add(word(4)),
            c: self.c.wrapping_add(word(8)),
        }
    }

    fn mixed(self) -> Self {
        let Self {
            mut a,
            mut b,
            mut c,
        } = self;
        a = a.wrapping_sub(c) ^ c.rotate_left(4);
        c = c.wrapping_add(b);
        b = b.wrapping_sub(a) ^ a.rotate_left(6);
        a = a.wrapping_add(c);
        c = c.wrapping_sub(b) ^ b.rotate_left(8);
        b = b.wrapping_add(a);
        a = a.wrapping_sub(c) ^ c.rotate_left(16);
        c = c.wrapping_add(b);
        b = b.wrapping_sub(a) ^ a.rotate_left(19);
        a = a.wrapping_add(c);
        c = c.wrapping_sub(b) ^ b.rotate_left(4);
        b = b.wrapping_add(a);
        Self { a, b, c }
    }

    fn finished(self) -> Self {
        let Self {
            mut a,
            mut b,
            mut c,
        } = self;
        c = (c ^ b).wrapping_sub(b.rotate_left(14));
        a = (a ^ c).wrapping_sub(c.rotate_left(11));
        b = (b ^ a).wrapping_sub(a.rotate_left(25));
        c = (c ^ b).wrapping_sub(b.rotate_left(16));
        a = (a ^ c).wrapping_sub(c.rotate_left(4));
        b = (b ^ a).wrapping_sub(a.rotate_left(14));
        c = (c ^ b).wrapping_sub(b.rotate_left(24));
        Self { a, b, c }
    }
}

pub struct Blocks<'a> {
    leading: &'a [[u8; 12]],
    last: &'a [u8; 12],
}

impl<'a> Blocks<'a> {
    pub fn of(bytes: &'a [u8]) -> Option<Self> {
        match bytes.as_chunks::<12>() {
            (blocks, []) => blocks
                .split_last()
                .map(|(last, leading)| Self { leading, last }),
            _ => None,
        }
    }

    pub fn lookup3(&self) -> u64 {
        let length = (self.leading.len() + 1) * 12;
        let Lanes { b, c, .. } = Lanes::seeded(length, SEEDS[0], SEEDS[1])
            .absorb_all(self.leading)
            .absorb(self.last)
            .finished();
        u64::from(c) << 32 | u64::from(b)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Digest {
    pub primary: u32,
    pub secondary: u32,
}

pub fn lookup3(bytes: &[u8], seed: Digest) -> Digest {
    let (blocks, tail) = bytes.as_chunks::<12>();
    let seeded = Lanes::seeded(bytes.len(), seed.primary, seed.secondary);
    let Lanes { b, c, .. } = match (blocks.split_last(), tail) {
        (None, []) => seeded,
        (Some((last, leading)), []) => seeded.absorb_all(leading).absorb(last).finished(),
        (_, tail) => {
            let mut last = [0; 12];
            last[..tail.len()].copy_from_slice(tail);
            seeded.absorb_all(blocks).absorb(&last).finished()
        }
    };
    Digest {
        primary: c,
        secondary: b,
    }
}
