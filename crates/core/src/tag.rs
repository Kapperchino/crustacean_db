use std::fmt::{Display, Formatter, Result};

#[repr(transparent)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Locality(pub i8);

impl Locality {
    pub const SPECIAL: Self = Self(-1);
    pub const LOG_ROUTER: Self = Self(-2);
    pub const REMOTE_LOG: Self = Self(-3);
    pub const UPGRADED: Self = Self(-4);
    pub const SATELLITE: Self = Self(-5);
    pub const LOG_ROUTER_MAPPED: Self = Self(-6);
    pub const TRANSACTION_STATE: Self = Self(-7);
    pub const BACKUP: Self = Self(-8);
    pub const INVALID: Self = Self(-99);

    pub fn is_pseudo(self) -> bool {
        matches!(self, Self::LOG_ROUTER_MAPPED | Self::BACKUP)
    }

    pub fn table_index(self) -> usize {
        let doubled = 2 * usize::from(self.0.unsigned_abs());
        match self.0 {
            0.. => doubled,
            _ => doubled + 1,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Tag {
    pub locality: Locality,
    pub id: u16,
}

impl Tag {
    pub const ENCODED_SIZE: usize = 3;
    pub const INVALID: Self = Self::special(0);
    pub const TRANSACTION_STATE: Self = Self::special(1);
    pub const CACHE: Self = Self::special(2);

    const fn special(id: u16) -> Self {
        Self {
            locality: Locality::SPECIAL,
            id,
        }
    }

    pub fn carries_transaction_state(self) -> bool {
        self.locality == Locality::TRANSACTION_STATE || self == Self::TRANSACTION_STATE
    }

    pub fn folded(self, count: i32) -> Self {
        Self {
            id: (i32::from(self.id) % count) as u16,
            ..self
        }
    }

    pub fn encoded(self) -> [u8; Self::ENCODED_SIZE] {
        let [locality] = self.locality.0.to_le_bytes();
        let [low, high] = self.id.to_le_bytes();
        [locality, low, high]
    }
}

impl From<[u8; Tag::ENCODED_SIZE]> for Tag {
    fn from([locality, low, high]: [u8; Self::ENCODED_SIZE]) -> Self {
        Self {
            locality: Locality(i8::from_le_bytes([locality])),
            id: u16::from_le_bytes([low, high]),
        }
    }
}

impl Display for Tag {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> Result {
        write!(formatter, "{}:{}", self.locality.0, self.id)
    }
}
