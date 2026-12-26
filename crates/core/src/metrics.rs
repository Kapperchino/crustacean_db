use std::{
    fmt,
    iter::Sum,
    ops::{Add, Mul, Sub},
};

pub const UNLIMITED: i64 = 1 << 60;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Metrics {
    pub bytes: i64,
    pub bytes_written: i64,
    pub ios: i64,
    pub bytes_read: i64,
    pub reads: i64,
}

impl Metrics {
    pub const UNLIMITED: Self = Self {
        bytes: UNLIMITED,
        bytes_written: UNLIMITED,
        ios: UNLIMITED,
        bytes_read: UNLIMITED,
        reads: UNLIMITED,
    };

    pub fn of_bytes(bytes: i64) -> Self {
        Self {
            bytes,
            ..Self::default()
        }
    }

    pub fn read_load(&self, empty_read_penalty: i64) -> i64 {
        self.bytes_read.max(self.reads * empty_read_penalty).max(0)
    }

    pub fn fits(&self, limit: &Self) -> bool {
        self.bytes <= limit.bytes
            && self.bytes_written <= limit.bytes_written
            && self.ios <= limit.ios
            && self.bytes_read <= limit.bytes_read
            && self.reads <= limit.reads
    }

    fn each(self, change: impl Fn(i64) -> i64) -> Self {
        Self {
            bytes: change(self.bytes),
            bytes_written: change(self.bytes_written),
            ios: change(self.ios),
            bytes_read: change(self.bytes_read),
            reads: change(self.reads),
        }
    }
}

impl Add for Metrics {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            bytes: self.bytes + other.bytes,
            bytes_written: self.bytes_written + other.bytes_written,
            ios: self.ios + other.ios,
            bytes_read: self.bytes_read + other.bytes_read,
            reads: self.reads + other.reads,
        }
    }
}

impl Sub for Metrics {
    type Output = Self;

    fn sub(self, other: Self) -> Self {
        [self, other.each(i64::wrapping_neg)].into_iter().sum()
    }
}

impl Mul<f64> for Metrics {
    type Output = Self;

    fn mul(self, share: f64) -> Self {
        self.each(|part| (part as f64 * share) as i64)
    }
}

impl Sum for Metrics {
    fn sum<I: Iterator<Item = Self>>(parts: I) -> Self {
        parts.fold(Self::default(), Self::add)
    }
}

impl fmt::Display for Metrics {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "Bytes: {}, BWritePerKSec: {}, iosPerKSec: {}, BReadPerKSec: {}, OpReadPerKSec: {}",
            self.bytes, self.bytes_written, self.ios, self.bytes_read, self.reads
        )
    }
}
