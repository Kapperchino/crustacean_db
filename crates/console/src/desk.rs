use std::fmt::{self, Display, Formatter};

use bytes::Bytes;
use crustacean_backup::{database::Transaction, uid::Uid};
use crustacean_core::version::Version;
use crustacean_management::{
    idempotency::{Estimating, Notary},
    mode::Clerk,
    replication::Surveyor,
};
use crustacean_runtime::{eventual::Eventual, fault::Fault, host::Operation};

use crate::{session::Extent, switches::Chosen};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Place {
    Cluster,
    Configuration,
    Tenant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Presence {
    Known,
    Missing,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Done,
    Failed,
    Misused,
    Leave,
}

impl Verdict {
    pub fn of(is_done: bool) -> Self {
        match is_done {
            true => Self::Done,
            false => Self::Failed,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Examination {
    Skipped,
    Thorough,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reboot {
    pub examination: Examination,
    pub seconds: i32,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Sampling {
    pub rate: f64,
    pub size: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scan {
    pub enabled: bool,
    pub restart: bool,
    pub ceiling: i64,
    pub interval: i64,
}

impl Display for Scan {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "consistency_scan_enabled = {}, restart =  {}, max_rate = {}, target_interval = {}",
            i32::from(self.enabled),
            i32::from(self.restart),
            self.ceiling,
            self.interval
        )
    }
}

pub trait Draft: Transaction {
    fn choose(&self, chosen: &Chosen) -> Result<(), Fault>;
    fn erase(&self, key: &[u8]) -> Result<(), Fault>;
}

pub struct Errand<'a, X: Draft> {
    pub words: &'a [Bytes],
    pub transaction: Option<X>,
    pub extent: Extent,
    pub version: Version,
    pub alarm: Option<Eventual<()>>,
}

pub trait Desk: Clone + 'static {
    type Host: Surveyor + Clerk + Notary;
    type Transaction: Draft + Estimating;

    fn host(&self) -> &Self::Host;
    fn begin(&self, place: Place) -> Self::Transaction;
    fn enter_tenant(&self, name: &[u8]) -> Operation<Presence>;
    fn leave_tenant(&self);
    fn say(&self, text: &[u8]);
    fn complain(&self, text: &[u8]);
    fn flush(&self);
    fn reason(&self, fault: Fault) -> String;
    fn read_line(&self, prompt: &str) -> Operation<Option<Bytes>>;
    fn remember(&self, line: &[u8]);
    fn interrupted(&self) -> Operation<()>;
    fn connected(&self) -> Operation<()>;
    fn show_status(&self) -> Operation<()>;
    fn unique_id(&self) -> Uid;
    fn letters(&self, count: usize) -> String;
    fn reboot(&self, addresses: &[u8], reboot: Reboot) -> Operation<u64>;
    fn snapshot(&self, id: &str, command: &[u8]) -> Operation<()>;
    fn recover_into(&self, datacenter: &[u8]) -> Operation<()>;
    fn advance(&self, version: Version) -> Operation<()>;
    fn sampling(&self) -> Operation<Sampling>;
    fn second_address(&self, worker: &[u8]) -> Result<Option<Bytes>, Fault>;
    fn partner(&self, listing: &[u8]) -> Result<Option<Uid>, Fault>;
    fn scan(&self, stored: &[u8]) -> Result<Scan, Fault>;
    fn scan_record(&self, stored: &[u8], scan: Scan) -> Result<Bytes, Fault>;
    fn schema(&self) -> Result<Bytes, Fault>;
    fn canonical(&self, place: &[u8]) -> Result<Bytes, Fault>;
    fn delegate(&self, errand: Errand<'_, Self::Transaction>) -> Operation<Verdict>;

    fn tell(&self, text: &str) {
        self.say(text.as_bytes());
    }

    fn warn(&self, text: &str) {
        self.complain(text.as_bytes());
    }
}
