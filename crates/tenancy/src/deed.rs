use bytes::Bytes;
use crustacean_backup::database::Transaction;
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Operation, Site},
};

pub type Deferred<T> = Box<dyn FnOnce() -> Operation<T>>;

const DECEPTION: Odds = Odds::Chance(0.1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Candour {
    Honest,
    Deceptive,
}

impl Candour {
    pub fn at(host: &impl Host, site: Site) -> Self {
        match host.misbehaves(site, DECEPTION) {
            true => Self::Deceptive,
            false => Self::Honest,
        }
    }
}

pub trait Deed: Transaction {
    fn defer(&self, key: &[u8]) -> Deferred<Option<Bytes>>;
    fn erase(&self, key: &[u8]) -> Result<(), Fault>;
    fn commit_with(&self, candour: Candour) -> Operation<()>;
}
