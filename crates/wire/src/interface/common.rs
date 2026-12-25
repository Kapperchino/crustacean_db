use anyhow::{Context, Result};
use bytes::Bytes;
use crustacean_core::{
    protocol::{Continuation, Row},
    version::Version,
};

use crate::{
    builder::{Builder, Position},
    domain::Flag,
    message::Message,
    reply::ReplyPromise,
    requests, table,
    uid::Uid,
    value::Value,
};

pub const NO_TENANT: i64 = -1;

table!(Void = 2010442 => {});

table!(SpanContext => { trace: Uid, span: u64, flags: u8 });

table!(AuthorizationToken => { signed: Bytes });

table!(TenantInfo => { id: i64, token: Option<AuthorizationToken> });

table!(ReadOptions => {
    kind: i32,
    cache_result: Flag,
    debug_id: Option<Uid>,
    consistency_check_start: Option<Version>,
    lock_aware: Flag,
});

table!(PingRequest = 4707015 => { reply: ReplyPromise<Void> });

requests!(PingRequest -> Void);

table!(KeyValue => { key: Bytes, value: Bytes });

table!(RangeResult => {
    rows: Vec<Row>,
    more: Continuation,
    read_through: Option<Bytes>,
    read_to_begin: Flag,
    read_through_end: Flag,
});

table!(LocalityEntry => { key: Bytes, value: Option<Bytes> });

table!(LocalityData => { entries: Vec<LocalityEntry> });

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VersionVector {
    pub newest: Version,
}

impl VersionVector {
    const LEN: usize = 16;
}

impl Value for VersionVector {
    fn place(&self, builder: &mut Builder) -> Position {
        builder.blob(Self::LEN, |out| {
            out[8..].copy_from_slice(&self.newest.0.to_le_bytes());
        })
    }

    fn fetch(message: &Message, at: usize) -> Result<Self> {
        message
            .blob(at)?
            .last_chunk()
            .map(|newest| Self {
                newest: Version(i64::from_le_bytes(*newest)),
            })
            .context("a version vector is too short")
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rows(pub Vec<Row>);

impl Rows {
    const LEN: usize = 4;

    fn split(rest: &mut Bytes) -> Result<Bytes> {
        let len = rest
            .split_first_chunk()
            .map(|(len, _)| u32::from_le_bytes(*len) as usize)
            .filter(|len| rest.len() - Self::LEN >= *len)
            .context("a row exceeds its message")?;
        let _ = rest.split_to(Self::LEN);
        Ok(rest.split_to(len))
    }
}

impl Value for Rows {
    fn place(&self, builder: &mut Builder) -> Position {
        let strings = || self.0.iter().flat_map(|row| [&row.key, &row.value]);
        let len = Self::LEN
            + strings()
                .map(|string| Self::LEN + string.len())
                .sum::<usize>();
        builder.blob(len, |out| {
            let (count, body) = out.split_at_mut(Self::LEN);
            count.copy_from_slice(&(self.0.len() as u32).to_le_bytes());
            strings().fold(body, |rest, string| {
                let (len, rest) = rest.split_at_mut(Self::LEN);
                let (copy, rest) = rest.split_at_mut(string.len());
                len.copy_from_slice(&(string.len() as u32).to_le_bytes());
                copy.copy_from_slice(string);
                rest
            });
        })
    }

    fn fetch(message: &Message, at: usize) -> Result<Self> {
        let mut rest = message.blob(at)?;
        let count = rest
            .split_first_chunk()
            .map(|(count, _)| u32::from_le_bytes(*count))
            .context("rows carry no count")?;
        let _ = rest.split_to(Self::LEN);
        (0..count)
            .map(|_| {
                Ok(Row {
                    key: Self::split(&mut rest)?,
                    value: Self::split(&mut rest)?,
                })
            })
            .collect::<Result<_>>()
            .map(Self)
    }
}

impl Value for Row {
    fn place(&self, builder: &mut Builder) -> Position {
        KeyValue {
            key: self.key.clone(),
            value: self.value.clone(),
        }
        .place(builder)
    }

    fn fetch(message: &Message, at: usize) -> Result<Self> {
        KeyValue::fetch(message, at).map(|KeyValue { key, value }| Self { key, value })
    }
}
