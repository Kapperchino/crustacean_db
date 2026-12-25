use std::ops::Range;

use anyhow::{Context, Result};
use bytes::Bytes;

use crate::layout::LEAD;

const PRESENT: usize = LEAD;

#[derive(Clone, Debug)]
pub struct Message(Bytes);

impl From<Bytes> for Message {
    fn from(bytes: Bytes) -> Self {
        Self(bytes)
    }
}

impl Message {
    pub fn array<const N: usize>(&self, at: usize) -> Result<[u8; N]> {
        self.0
            .get(at..)
            .and_then(|rest| rest.first_chunk())
            .copied()
            .context("message ends inside a value")
    }

    pub fn count(&self, at: usize) -> Result<usize> {
        self.array(at)
            .map(|bytes| u32::from_le_bytes(bytes) as usize)
    }

    pub fn follow(&self, slot: usize) -> Result<usize> {
        self.count(slot).map(|offset| slot + offset)
    }

    pub fn blob(&self, at: usize) -> Result<Bytes> {
        let begin = at + LEAD;
        let len = self.count(at)?;
        self.within(begin, len).map(|range| self.0.slice(range))
    }

    pub fn elements(&self, at: usize, size: usize) -> Result<impl Iterator<Item = usize> + use<>> {
        let begin = at + LEAD;
        let len = self.count(at)?.saturating_mul(size);
        self.within(begin, len).map(|range| range.step_by(size))
    }

    pub fn table(&self, at: usize) -> Result<Fields<'_>> {
        let distance = i32::from_le_bytes(self.array(at)?) as isize;
        let vtable = at
            .checked_add_signed(distance.wrapping_neg())
            .context("vtable lies outside the message")?;
        let encoded = u16::from_le_bytes(self.array(vtable)?);
        Ok(Fields {
            message: self,
            table: at,
            entries: vtable + LEAD..vtable + usize::from(encoded),
        })
    }

    fn within(&self, begin: usize, len: usize) -> Result<Range<usize>> {
        begin
            .checked_add(len)
            .filter(|end| *end <= self.0.len())
            .map(|end| begin..end)
            .context("length exceeds the message")
    }
}

pub struct Fields<'a> {
    message: &'a Message,
    table: usize,
    entries: Range<usize>,
}

impl<'a> Fields<'a> {
    pub fn message(&self) -> &'a Message {
        self.message
    }

    pub fn take(&mut self) -> Result<usize> {
        let entry = self.entries.start;
        self.entries.start += 2;
        Some(entry)
            .filter(|entry| *entry < self.entries.end)
            .map(|entry| self.message.array(entry).map(u16::from_le_bytes))
            .transpose()?
            .map(usize::from)
            .filter(|offset| *offset >= PRESENT)
            .map(|offset| self.table + offset)
            .context("field is absent")
    }
}
