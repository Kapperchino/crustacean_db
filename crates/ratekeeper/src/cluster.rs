use bytes::Bytes;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{ledger::Cause, tag::Tag};

#[derive(Clone, Debug)]
pub struct Row {
    pub key: Bytes,
    pub value: Bytes,
}

#[derive(Clone, Copy, Debug)]
pub struct Section {
    pub begin: &'static [u8],
    pub end: &'static [u8],
}

pub trait Transaction {
    fn restart(&self);
    fn prepare(&self);
    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>>;
    fn scan(&self, section: Section) -> Operation<Vec<Row>>;
    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault>;
    fn watch(&self, key: &[u8]) -> Operation<()>;
    fn commit(&self) -> Operation<()>;
    fn recover(&self, fault: Fault) -> Operation<()>;
}

#[derive(Clone, Copy, Debug)]
pub struct Imposition<'a> {
    pub tag: &'a Tag,
    pub rate: f64,
    pub duration: f64,
    pub expiration: f64,
    pub cause: Cause,
}

pub trait Cluster: 'static {
    type Transaction: Transaction;

    fn transaction(&self) -> Self::Transaction;
    fn tag(&self, text: Bytes) -> Tag;
    fn impose(&self, imposition: Imposition<'_>) -> Result<Operation<()>, Fault>;
    fn expire_throttles(&self);
}
