use crate::error::ErrorCode;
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

impl TryFrom<&[u8]> for Versionstamp {
    type Error = ErrorCode;

    fn try_from(bytes: &[u8]) -> Result<Self, ErrorCode> {
        bytes
            .split_first_chunk::<8>()
            .and_then(|(version, batch)| {
                let batch = <[u8; 2]>::try_from(batch).ok()?;
                Some(Self {
                    version: Version(i64::from_be_bytes(*version)),
                    batch: u16::from_be_bytes(batch),
                })
            })
            .ok_or(ErrorCode::INTERNAL_ERROR)
    }
}
