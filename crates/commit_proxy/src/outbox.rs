use std::{collections::BTreeSet, ffi::CStr, iter::once};

use crustacean_core::{error::ErrorCode, interval::Interval, tag::Tag};

use crate::{change::Change, system::SYSTEM, uid::Uid};

pub type Audience = BTreeSet<Tag>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Notice<'a> {
    Silent,
    Privatized(&'static CStr),
    ServerKeys {
        server: Uid,
        position: usize,
    },
    Checkpoint {
        server: Uid,
        position: usize,
        checkpoint: &'a [u8],
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Assignment<'a> {
    pub key: &'a [u8],
    pub value: &'a [u8],
}

pub trait Outbox {
    fn open(&mut self);
    fn send(
        &mut self,
        notice: Notice,
        audience: &Audience,
        change: Change,
    ) -> Result<(), ErrorCode>;
    fn send_cached_range(
        &mut self,
        audience: &Audience,
        begin: Assignment,
        end: Assignment,
    ) -> Result<(), ErrorCode>;
    fn send_protocol(&mut self, kind: &'static CStr, audience: &Audience) -> Result<(), ErrorCode>;
}

pub fn private(key: &[u8]) -> Vec<u8> {
    once(SYSTEM).chain(key.iter().copied()).collect()
}

pub trait Announce: Outbox {
    fn announce(
        &mut self,
        notice: Notice,
        audience: &Audience,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), ErrorCode> {
        let key = private(key);
        self.send(notice, audience, Change::Set { key: &key, value })
    }

    fn retract(
        &mut self,
        notice: Notice,
        audience: &Audience,
        interval: Interval,
    ) -> Result<(), ErrorCode> {
        let (begin, end) = (private(interval.begin()), private(interval.end()));
        let interval = Interval::new(&begin, &end).expect("a shared prefix keeps the order");
        self.send(notice, audience, Change::Clear(interval))
    }
}

impl<T: Outbox + ?Sized> Announce for T {}
