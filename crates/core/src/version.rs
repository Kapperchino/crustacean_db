use serde::{Deserialize, Serialize};

#[repr(transparent)]
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Version(pub i64);

impl Version {
    pub const NONE: Self = Self(-1);
    pub const LAST: Self = Self(i64::MAX);

    pub fn previous(self) -> Self {
        Self(self.0 - 1)
    }

    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Versionstamp {
    pub version: Version,
    pub batch: u16,
}

impl Versionstamp {
    pub const LEN: usize = 10;

    pub fn to_bytes(self) -> [u8; Self::LEN] {
        let version = self.version.0.to_be_bytes();
        let batch = self.batch.to_be_bytes();
        std::array::from_fn(|index| match index {
            0..8 => version[index],
            _ => batch[index - 8],
        })
    }
}
