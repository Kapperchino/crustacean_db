use anyhow::{Context, Result};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use crustacean_core::{
    protocol::{Continuation, Row},
    tag::{Locality, Tag},
    version::Version,
};

use crate::{
    builder::{Builder, Position},
    domain::Flag,
    message::Message,
    reply::ReplyPromise,
    requests,
    streaming::Streamed,
    table,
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

table!(streamed LocalityEntry => { key: Bytes, value: Option<Bytes> });

table!(LocalityData => { entries: Vec<LocalityEntry> });

impl Streamed for LocalityData {
    fn write(&self, output: &mut BytesMut) {
        (self.entries.len() as u64).write(output);
        self.entries.iter().for_each(|entry| entry.write(output));
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        (0..u64::read(input)?)
            .map(|_| LocalityEntry::read(input))
            .collect::<Result<_>>()
            .map(|entries| Self { entries })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TagCommit {
    pub tag: Tag,
    pub version: Version,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionVector {
    pub newest: Version,
    pub commits: Vec<TagCommit>,
}

#[derive(Clone, Copy)]
struct LocalityRun {
    locality: Locality,
    len: u16,
}

#[derive(Clone, Copy)]
struct Width(u8);

impl Width {
    const LARGEST: u8 = 8;

    fn holding(largest: u64) -> Self {
        Self(match largest {
            0..=0xff => 1,
            0x100..=0xffff => 2,
            0x1_0000..=0xffff_ffff => 4,
            _ => Self::LARGEST,
        })
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        Some(u8::read(input)?)
            .filter(|width| *width <= Self::LARGEST)
            .map(Self)
            .context("a version vector holds numbers of an unknown width")
    }

    fn write_number(self, number: u64, output: &mut BytesMut) {
        output.put_uint_le(number, usize::from(self.0));
    }

    fn read_number(self, input: &mut Bytes) -> Result<u64> {
        Ok(input.try_get_uint_le(usize::from(self.0))?)
    }
}

impl VersionVector {
    pub const fn at(newest: Version) -> Self {
        Self {
            newest,
            commits: Vec::new(),
        }
    }

    fn write_commits(&self, output: &mut BytesMut) {
        let runs = || {
            self.commits
                .chunk_by(|left, right| left.tag.locality == right.tag.locality)
        };
        let versions = || self.commits.iter().map(|commit| commit.version.0);
        let oldest = versions().min().unwrap_or_default();
        let largest_id = self.commits.iter().map(|commit| commit.tag.id).max();
        let ids = Width::holding(largest_id.unwrap_or_default().into());
        let ages = Width::holding((versions().max().unwrap_or_default() - oldest) as u64);
        (runs().count() as u64).write(output);
        runs().for_each(|run| {
            run[0].tag.locality.write(output);
            (run.len() as u16).write(output);
        });
        [ids, ages].iter().for_each(|width| width.0.write(output));
        oldest.write(output);
        (self.commits.len() as u64).write(output);
        self.commits.iter().for_each(|commit| {
            ids.write_number(commit.tag.id.into(), output);
            ages.write_number((commit.version.0 - oldest) as u64, output);
        });
    }

    fn read_commits(runs: &[LocalityRun], input: &mut Bytes) -> Result<Vec<TagCommit>> {
        let [ids, ages] = [Width::read(input)?, Width::read(input)?];
        let oldest = i64::read(input)?;
        let _ = u64::read(input)?;
        runs.iter()
            .flat_map(|run| std::iter::repeat_n(run.locality, run.len.into()))
            .map(|locality| {
                let id = ids.read_number(input)? as u16;
                Ok(TagCommit {
                    tag: Tag { locality, id },
                    version: Version(oldest.wrapping_add(ages.read_number(input)? as i64)),
                })
            })
            .collect()
    }
}

impl Streamed for VersionVector {
    fn write(&self, output: &mut BytesMut) {
        match self.commits.is_empty() {
            true => 0u64.write(output),
            false => self.write_commits(output),
        }
        self.newest.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self> {
        let runs = (0..u64::read(input)?)
            .map(|_| {
                Ok(LocalityRun {
                    locality: Locality::read(input)?,
                    len: u16::read(input)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let commits = match runs.is_empty() {
            true => Vec::new(),
            false => Self::read_commits(&runs, input)?,
        };
        Ok(Self {
            newest: Version::read(input)?,
            commits,
        })
    }
}

impl Value for VersionVector {
    fn place(&self, builder: &mut Builder) -> Position {
        let encoded = self.streamed();
        builder.blob(encoded.len(), |out| out.copy_from_slice(&encoded))
    }

    fn fetch(message: &Message, at: usize) -> Result<Self> {
        Self::parse(message.blob(at)?)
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
