use std::fmt::{Display, Formatter, Result};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(C)]
pub struct Uid {
    first: u64,
    second: u64,
}

impl Uid {
    pub const LEN: usize = 16;

    pub const fn new(first: u64, second: u64) -> Self {
        Self { first, second }
    }

    pub fn encoded(self) -> [u8; Self::LEN] {
        (u128::from(self.second) << 64 | u128::from(self.first)).to_le_bytes()
    }

    pub fn abbreviated(self) -> String {
        format!("{:016x}", self.first)
    }

    pub fn leading(text: &[u8]) -> Self {
        let bytes = text.first_chunk().expect("an identifier is 16 bytes long");
        Self::from(*bytes)
    }

    pub fn from_tuple(packed: &[u8]) -> Self {
        let element = packed.get(1..).expect("a tuple starts with a type code");
        let unescaped: Vec<u8> = element
            .iter()
            .enumerate()
            .filter(|(index, byte)| **byte != 0xff || *index == 0 || element[index - 1] != 0)
            .map(|(_, byte)| *byte)
            .collect();
        Self::leading(&unescaped)
    }
}

impl From<[u8; Uid::LEN]> for Uid {
    fn from(bytes: [u8; Self::LEN]) -> Self {
        let joined = u128::from_le_bytes(bytes);
        Self {
            first: joined as u64,
            second: (joined >> 64) as u64,
        }
    }
}

impl From<[u64; 2]> for Uid {
    fn from([first, second]: [u64; 2]) -> Self {
        Self { first, second }
    }
}

impl From<Uid> for [u64; 2] {
    fn from(id: Uid) -> Self {
        [id.first, id.second]
    }
}

impl Display for Uid {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Result {
        write!(formatter, "{:016x}{:016x}", self.first, self.second)
    }
}
