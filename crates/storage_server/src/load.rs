use std::ops::{Add, Sub};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct Load {
    pub bytes: i64,
    pub written: i64,
    pub operations: i64,
    pub read: i64,
    pub reads: i64,
}

impl Load {
    fn combine(self, other: Self, combine: impl Fn(i64, i64) -> i64) -> Self {
        Self {
            bytes: combine(self.bytes, other.bytes),
            written: combine(self.written, other.written),
            operations: combine(self.operations, other.operations),
            read: combine(self.read, other.read),
            reads: combine(self.reads, other.reads),
        }
    }

    pub fn fits(&self, most: Self) -> bool {
        self.bytes <= most.bytes
            && self.written <= most.written
            && self.operations <= most.operations
            && self.read <= most.read
            && self.reads <= most.reads
    }

    pub fn is_started(&self) -> bool {
        self.bytes != 0 || self.written != 0 || self.operations != 0
    }
}

impl Add for Load {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        self.combine(other, i64::wrapping_add)
    }
}

impl Sub for Load {
    type Output = Self;

    fn sub(self, other: Self) -> Self {
        self.combine(other, i64::wrapping_sub)
    }
}
