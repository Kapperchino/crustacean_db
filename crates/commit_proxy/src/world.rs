use bytes::Bytes;
use crustacean_core::{error::ErrorCode, interval::Interval, version::Version};
use crustacean_runtime::event::Event;

use crate::{metadata::Occasion, tenants::TenantEntry, uid::Uid};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub key: Bytes,
    pub value: Bytes,
}

pub trait StateStore {
    fn get(&self, key: &[u8]) -> Option<Bytes>;
    fn scan(&self, interval: Interval) -> Vec<Row>;
    fn set(&self, key: &[u8], value: &[u8]);
    fn clear(&self, interval: Interval);
}

pub trait Contact: Clone {
    fn id(&self) -> Uid;
    fn original(&self) -> Option<Uid>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checkpoint {
    pub servers: Vec<Uid>,
    pub description: Bytes,
}

pub trait Formats {
    type Contact: Contact;

    fn blank_contact(&self) -> Self::Contact;
    fn contact(&self, listing: &[u8]) -> Result<Self::Contact, ErrorCode>;
    fn tenant(&self, entry: &[u8]) -> Result<TenantEntry, ErrorCode>;
    fn stored_tenant(&self, entry: &[u8]) -> Result<TenantEntry, ErrorCode>;
    fn checkpoint(&self, checkpoint: &[u8]) -> Result<Checkpoint, ErrorCode>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Restore<'a> {
    pub name: &'a [u8],
    pub begin: Version,
    pub end: Version,
    pub added_prefix: &'a [u8],
    pub removed_prefix: &'a [u8],
}

pub trait Restores {
    fn advance(&self, restore: Restore);
    fn set_version(&self, name: &[u8], key: &[u8], version: Version);
    fn clear_versions(&self, name: &[u8], keys: Interval);
    fn forget(&self, first: &[u8], end: Option<&[u8]>);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    Withheld,
    Sent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Occurrence<'a> {
    ClientInfo,
    Registration,
    Restart,
    Overwrite {
        previous: Option<&'a [u8]>,
        delivery: Delivery,
        occasion: Occasion,
    },
}

pub trait World: StateStore + Formats + Clone {
    fn report(&self, event: Event);
    fn report_change(&self, position: usize, occurrence: Occurrence) -> Result<(), ErrorCode>;
    fn validates(&self) -> bool;
}
