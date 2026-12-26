use crustacean_backup::uid::Uid;
use crustacean_core::{
    address::{Address, Contact},
    version::Version,
};
use crustacean_runtime::{fault::Fault, host::Host};

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Limits {
    pub rows: usize,
    pub versions_per_second: f64,
}

pub trait Office: Host {
    type Transaction;

    fn limits(&self) -> Limits;
    fn unique_id(&self) -> Uid;
    fn follow(&self, transaction: &Self::Transaction, id: Uid);
    fn announce(&self, message: &str);
    fn forget_feed(&self, id: &[u8]);
    fn contact(&self, listing: &[u8]) -> Result<Contact, Fault>;
    fn logs(&self, listing: &[u8]) -> Result<Vec<Address>, Fault>;
}

pub fn announce_version(office: &impl Office, version: Version) {
    office.announce(&format!("Current read version is {}\n", version.0));
}
