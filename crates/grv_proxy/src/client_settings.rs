use bytes::Bytes;
use crustacean_core::{error::ErrorCode, tuple};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SettingsVersion(pub i64);

impl SettingsVersion {
    pub fn refreshed(self, stored: Option<[u8; 8]>) -> Self {
        stored.map_or(self, |stored| Self(i64::from_be_bytes(stored)))
    }

    pub fn serve(self, known: Self) -> Result<Self, ErrorCode> {
        match known.0 <= self.0 {
            true => Ok(self),
            false => Err(ErrorCode::FUTURE_VERSION),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct LegacySettings {
    pub sample_rate: Option<f64>,
    pub size_limit: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Migration {
    pub sample_rate: Option<Bytes>,
    pub size_limit: Option<Bytes>,
}

impl From<LegacySettings> for Migration {
    fn from(legacy: LegacySettings) -> Self {
        Self {
            sample_rate: legacy.sample_rate.map(tuple::of_real),
            size_limit: legacy.size_limit.map(tuple::of_integer),
        }
    }
}
