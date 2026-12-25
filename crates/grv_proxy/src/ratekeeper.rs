use crustacean_core::version::Version;
use crustacean_ratekeeper::gate::Quota;
use crustacean_runtime::host::Operation;

use crate::allowance::Limits;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Detail {
    Summary,
    Everything,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Usage {
    pub transactions: i64,
    pub batch_transactions: i64,
    pub version: Version,
    pub detail: Detail,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Ruling {
    pub rates: Limits,
    pub lease: f64,
}

pub trait Ratekeeper: 'static {
    fn name(&self) -> Option<String>;
    fn ask(&self, usage: Usage) -> Operation<Ruling>;
    fn adopt(&self, detail: Detail) -> Option<Vec<Quota>>;
    fn expire(&self);
}
