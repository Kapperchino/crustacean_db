use std::ops::Range;

use bytes::Bytes;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::codec::Coded;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    Absent,
    Present,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub key: Bytes,
    pub value: Bytes,
}

impl Coded for Row {
    fn write(&self, output: &mut Vec<u8>) {
        self.key.write(output);
        self.value.write(output);
    }

    fn read(input: &mut Bytes) -> Result<Self, Fault> {
        Ok(Self {
            key: Bytes::read(input)?,
            value: Bytes::read(input)?,
        })
    }
}

pub trait Store: 'static {
    fn presence(&self) -> Presence;
    fn read(&self, key: &Bytes) -> Operation<Option<Bytes>>;
    fn scan(&self, range: Range<Bytes>) -> Operation<Vec<Row>>;
    fn set(&self, key: &Bytes, value: &Bytes) -> Result<(), Fault>;
    fn clear(&self, key: &Bytes) -> Result<(), Fault>;
    fn commit(&self) -> Operation<()>;
    fn clear_range(&self, range: Range<Bytes>) -> Result<(), Fault>;
    fn failure(&self) -> Operation<()>;
}
