use bytes::Bytes;
use crustacean_core::version::Version;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Layout {
    pub versions_per_block: i64,
    pub part_bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogPart<'a> {
    pub key: Bytes,
    pub value: &'a [u8],
}

pub struct LogEntry {
    prefix: Bytes,
    part_bytes: usize,
}

impl LogEntry {
    pub fn new(destination: &[u8], version: Version, layout: Layout) -> Self {
        let block = (version.0 / layout.versions_per_block) as i32;
        let [spread, ..] = scattered(block as u32).to_le_bytes();
        let position = version.0.to_be_bytes();
        Self {
            prefix: [destination, &[spread], &position].concat().into(),
            part_bytes: layout.part_bytes,
        }
    }

    pub fn parts<'a>(&self, value: &'a [u8]) -> impl Iterator<Item = LogPart<'a>> {
        value
            .chunks(self.part_bytes)
            .zip(0_u32..)
            .map(|(value, part)| LogPart {
                key: [self.prefix.as_ref(), &part.to_be_bytes()].concat().into(),
                value,
            })
    }
}

fn scattered(word: u32) -> u32 {
    let start = 0xdead_beef_u32.wrapping_add(4);
    let absorb =
        |into: u32, from: u32, turn: u32| (into ^ from).wrapping_sub(from.rotate_left(turn));
    let (a, b, c) = (start.wrapping_add(word), start, start);
    let c = absorb(c, b, 14);
    let a = absorb(a, c, 11);
    let b = absorb(b, a, 25);
    let c = absorb(c, b, 16);
    let a = absorb(a, c, 4);
    let b = absorb(b, a, 14);
    absorb(c, b, 24)
}
