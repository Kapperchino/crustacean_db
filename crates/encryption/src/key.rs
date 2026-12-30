use std::fmt;

use bytes::Bytes;
use crustacean_core::chained::Scatter;

const MIXING_FACTOR: u64 = 0xc6a4_a793_5bd1_e995;
const MIXING_SHIFT: u32 = 47;
const MIXING_OFFSET: u64 = 0xe654_6b64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(transparent)]
pub struct DomainId(pub i64);

impl DomainId {
    pub const INVALID: Self = Self(-1);
    pub const SYSTEM: Self = Self(-2);
    pub const HEADER: Self = Self(-3);
    pub const DEFAULT: Self = Self(-4);
}

impl Scatter for DomainId {
    fn scatter(&self) -> u64 {
        self.0.scatter()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct KeyId(pub u64);

impl KeyId {
    pub const INVALID: Self = Self(0);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckValue(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct KeyAddress {
    pub domain: DomainId,
    pub key: KeyId,
}

impl Scatter for KeyAddress {
    fn scatter(&self) -> u64 {
        [self.domain.scatter(), self.key.0].into_iter().fold(0, mix)
    }
}

pub fn mix(mixed: u64, part: u64) -> u64 {
    let part = part.wrapping_mul(MIXING_FACTOR);
    let part = (part ^ (part >> MIXING_SHIFT)).wrapping_mul(MIXING_FACTOR);
    (mixed ^ part)
        .wrapping_mul(MIXING_FACTOR)
        .wrapping_add(MIXING_OFFSET)
}

pub struct Redacted(usize);

impl From<&[u8]> for Redacted {
    fn from(secret: &[u8]) -> Self {
        Self(secret.len())
    }
}

impl fmt::Debug for Redacted {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "<{} bytes>", self.0)
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct CipherKey {
    pub address: KeyAddress,
    pub secret: Bytes,
    pub check: CheckValue,
}

impl fmt::Debug for CipherKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CipherKey")
            .field("address", &self.address)
            .field("secret", &Redacted::from(&self.secret[..]))
            .field("check", &self.check)
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interval {
    Unspecified,
    Endless,
    Seconds(i64),
}

impl Interval {
    fn ending(self, now: i64, unspecified: i64) -> i64 {
        match self {
            Self::Unspecified => unspecified,
            Self::Endless => i64::MAX,
            Self::Seconds(seconds) => now.saturating_add(seconds),
        }
    }
}

impl From<Option<i64>> for Interval {
    fn from(seconds: Option<i64>) -> Self {
        match seconds {
            None | Some(0) => Self::Unspecified,
            Some(..0) => Self::Endless,
            Some(seconds) => Self::Seconds(seconds),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Grant {
    pub key: CipherKey,
    pub refresh_after: Option<i64>,
    pub expire_after: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Validity {
    pub refresh_at: i64,
    pub expire_at: i64,
}

impl Validity {
    pub const ENDLESS: Self = Self {
        refresh_at: i64::MAX,
        expire_at: i64::MAX,
    };

    pub fn starting(now: i64, lifetime: i64, refresh: Interval, expiry: Interval) -> Self {
        let refresh_at = refresh.ending(now, now.saturating_add(lifetime));
        Self {
            refresh_at,
            expire_at: expiry.ending(now, refresh_at),
        }
    }

    pub fn without_refresh(self) -> Self {
        Self {
            refresh_at: i64::MAX,
            ..self
        }
    }

    pub fn is_stale(&self, now: f64) -> bool {
        now > self.refresh_at as f64
    }

    pub fn is_expired(&self, now: f64) -> bool {
        now > self.expire_at as f64
    }

    pub fn ends_before(&self, moment: i64) -> bool {
        moment > self.expire_at || moment > self.refresh_at
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatedKey {
    pub key: CipherKey,
    pub validity: Validity,
}
