use crustacean_core::interval::Interval;

use crate::{
    stamp::placeholder,
    tenants::{PREFIX, owner},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change<'a> {
    Set { key: &'a [u8], value: &'a [u8] },
    Clear(Interval<'a>),
    InvertedClear { begin: &'a [u8], end: &'a [u8] },
    Update { key: &'a [u8], operand: &'a [u8] },
    StampKey { key: &'a [u8], value: &'a [u8] },
    Other { key: &'a [u8] },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Touched<'a> {
    Key(&'a [u8]),
    Keys(Interval<'a>),
    Nothing,
}

impl<'a> Change<'a> {
    pub fn clear(begin: &'a [u8], end: &'a [u8]) -> Self {
        Interval::new(begin, end).map_or(Self::InvertedClear { begin, end }, Self::Clear)
    }

    pub fn first(&self) -> &'a [u8] {
        match *self {
            Self::Set { key, .. }
            | Self::Update { key, .. }
            | Self::StampKey { key, .. }
            | Self::Other { key } => key,
            Self::Clear(interval) => interval.begin(),
            Self::InvertedClear { begin, .. } => begin,
        }
    }

    pub fn touched(&self) -> Touched<'a> {
        match *self {
            Self::Set { key, .. } | Self::Update { key, .. } | Self::StampKey { key, .. } => {
                Touched::Key(key)
            }
            Self::Clear(interval) => Touched::Keys(interval),
            Self::InvertedClear { .. } | Self::Other { .. } => Touched::Nothing,
        }
    }

    pub fn owner(&self) -> Option<i64> {
        match *self {
            Self::StampKey { key, .. } if stamps_the_owner(key) => None,
            Self::Set { key, .. } | Self::Update { key, .. } | Self::StampKey { key, .. } => {
                owner(key)
            }
            Self::Clear(_) | Self::InvertedClear { .. } | Self::Other { .. } => None,
        }
    }
}

fn stamps_the_owner(key: &[u8]) -> bool {
    placeholder(key).is_some_and(|offset| i64::from(offset) < PREFIX as i64)
}
