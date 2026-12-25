use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_commit_proxy::{
    metadata::Occasion,
    tenants::{TenantEntry, TenantLock},
    uid::Uid,
    world::{Checkpoint, Contact, Delivery, Formats, Occurrence, Row, StateStore, World},
};
use crustacean_core::{error::ErrorCode, interval::Interval, key::KeyRange};
use crustacean_runtime::{event::Event, fault::Fault, host::Host};
use crustacean_storage::table::{Change, Limits, Order};

use crate::{
    host::FlowHost,
    memory::{Collector, Items, decoded, settled},
    mutation::RawMutation,
    queue::shared,
    store::Store,
};

pub type RawContact = c_void;

#[repr(C)]
struct Identity {
    id: Uid,
    original: Uid,
    has_original: i32,
}

#[repr(C)]
pub struct RawTenant {
    id: i64,
    name: Items<u8>,
    stored: Items<u8>,
    locked: i32,
}

#[repr(C)]
pub struct RawCheckpoint {
    servers: Items<Uid>,
    description: Items<u8>,
}

impl From<RawCheckpoint> for Checkpoint {
    fn from(raw: RawCheckpoint) -> Self {
        Self {
            servers: unsafe { raw.servers.as_slice() }.to_vec(),
            description: unsafe { raw.description.to_bytes() },
        }
    }
}

#[repr(C)]
struct RawOccurrence {
    form: i32,
    sent: i32,
    recovering: i32,
    previous: Items<u8>,
}

impl From<Occurrence<'_>> for RawOccurrence {
    fn from(occurrence: Occurrence) -> Self {
        let plain = |form| Self {
            form,
            sent: 0,
            recovering: 0,
            previous: Items::from([].as_slice()),
        };
        match occurrence {
            Occurrence::ClientInfo => plain(0),
            Occurrence::Registration => plain(1),
            Occurrence::Restart => plain(2),
            Occurrence::Overwrite {
                previous,
                delivery,
                occasion,
            } => Self {
                form: 3,
                sent: match delivery {
                    Delivery::Withheld => 0,
                    Delivery::Sent => 1,
                },
                recovering: match occasion {
                    Occasion::Commit { .. } => 0,
                    Occasion::Recovery => 1,
                },
                previous: Items::from(previous.unwrap_or(b"(none)")),
            },
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_validates() -> i32;
    fn crustacean_contact_blank() -> *mut RawContact;
    fn crustacean_contact_decode(listing: Items<u8>, contact: Collector<*mut RawContact>) -> i32;
    fn crustacean_contact_retain(contact: *mut RawContact);
    fn crustacean_contact_release(contact: *mut RawContact);
    fn crustacean_contact_identity(contact: *const RawContact) -> Identity;
    fn crustacean_tenant_decode(entry: Items<u8>, tenant: Collector<RawTenant>) -> i32;
    fn crustacean_stored_tenant_decode(entry: Items<u8>, tenant: Collector<RawTenant>) -> i32;
    fn crustacean_checkpoint_decode(
        encoded: Items<u8>,
        checkpoint: Collector<RawCheckpoint>,
    ) -> i32;
    fn crustacean_report_change(
        id: Uid,
        mutation: *const RawMutation,
        occurrence: RawOccurrence,
    ) -> i32;
}

pub struct FlowContact(NonNull<RawContact>);

impl FlowContact {
    pub fn as_ptr(&self) -> *const RawContact {
        self.0.as_ptr()
    }

    fn identity(&self) -> Identity {
        unsafe { crustacean_contact_identity(self.0.as_ptr()) }
    }
}

impl From<*mut RawContact> for FlowContact {
    fn from(contact: *mut RawContact) -> Self {
        Self(NonNull::new(contact).expect("a contact is created"))
    }
}

impl Clone for FlowContact {
    fn clone(&self) -> Self {
        unsafe { crustacean_contact_retain(self.0.as_ptr()) };
        Self(self.0)
    }
}

impl Drop for FlowContact {
    fn drop(&mut self) {
        unsafe { crustacean_contact_release(self.0.as_ptr()) };
    }
}

impl Contact for FlowContact {
    fn id(&self) -> Uid {
        self.identity().id
    }

    fn original(&self) -> Option<Uid> {
        let identity = self.identity();
        Some(identity.original).filter(|_| identity.has_original != 0)
    }
}

impl From<RawTenant> for TenantEntry {
    fn from(raw: RawTenant) -> Self {
        Self {
            id: raw.id,
            name: unsafe { raw.name.to_bytes() },
            lock: match raw.locked {
                0 => TenantLock::Open,
                _ => TenantLock::Restricted,
            },
            stored: unsafe { raw.stored.to_bytes() },
        }
    }
}

fn range_of(interval: Interval) -> KeyRange {
    KeyRange::new(
        Bytes::copy_from_slice(interval.begin()),
        Bytes::copy_from_slice(interval.end()),
    )
    .expect("an interval is ordered")
}

#[derive(Clone)]
pub struct FlowWorld {
    store: Rc<Store>,
    host: FlowHost,
    mutations: *const RawMutation,
}

impl FlowWorld {
    pub unsafe fn new(store: *const Store, id: [u64; 2]) -> Self {
        unsafe { Self::applying(store, id, &Items::from([].as_slice())) }
    }

    pub unsafe fn applying(
        store: *const Store,
        id: [u64; 2],
        mutations: &Items<RawMutation>,
    ) -> Self {
        Self {
            store: unsafe { shared(store) },
            host: FlowHost { id },
            mutations: mutations.as_ptr(),
        }
    }
}

impl FlowWorld {
    pub fn scan_some(&self, keys: &KeyRange, limits: Limits) -> Vec<Row> {
        self.store
            .scan(keys, limits, Order::Ascending)
            .rows
            .into_iter()
            .map(|row| Row {
                key: row.key,
                value: row.value,
            })
            .collect()
    }
}

impl StateStore for FlowWorld {
    fn get(&self, key: &[u8]) -> Option<Bytes> {
        self.store.get(key)
    }

    fn scan(&self, interval: Interval) -> Vec<Row> {
        let limits = Limits {
            rows: usize::MAX,
            bytes: i64::MAX,
        };
        self.scan_some(&range_of(interval), limits)
    }

    fn set(&self, key: &[u8], value: &[u8]) {
        self.store.change(Change::Set {
            key: Bytes::copy_from_slice(key),
            value: Bytes::copy_from_slice(value),
        });
    }

    fn clear(&self, interval: Interval) {
        self.store.change(Change::Clear(range_of(interval)));
    }
}

impl Formats for FlowWorld {
    type Contact = FlowContact;

    fn blank_contact(&self) -> FlowContact {
        FlowContact::from(unsafe { crustacean_contact_blank() })
    }

    fn contact(&self, listing: &[u8]) -> Result<FlowContact, ErrorCode> {
        decoded(|contact| unsafe { crustacean_contact_decode(Items::from(listing), contact) })?
            .pop()
            .ok_or_else(|| Fault::violated("a decoded value was collected").code)
    }

    fn tenant(&self, entry: &[u8]) -> Result<TenantEntry, ErrorCode> {
        decoded(|tenant| unsafe { crustacean_tenant_decode(Items::from(entry), tenant) })?
            .pop()
            .ok_or_else(|| Fault::violated("a decoded value was collected").code)
    }

    fn stored_tenant(&self, entry: &[u8]) -> Result<TenantEntry, ErrorCode> {
        decoded(|tenant| unsafe { crustacean_stored_tenant_decode(Items::from(entry), tenant) })?
            .pop()
            .ok_or_else(|| Fault::violated("a decoded value was collected").code)
    }

    fn checkpoint(&self, encoded: &[u8]) -> Result<Checkpoint, ErrorCode> {
        decoded(|checkpoint| unsafe {
            crustacean_checkpoint_decode(Items::from(encoded), checkpoint)
        })?
        .pop()
        .ok_or_else(|| Fault::violated("a decoded value was collected").code)
    }
}

impl World for FlowWorld {
    fn report(&self, event: Event) {
        self.host.report(event);
    }

    fn report_change(&self, position: usize, occurrence: Occurrence) -> Result<(), ErrorCode> {
        settled(unsafe {
            let mutation = self.mutations.add(position);
            crustacean_report_change(self.host.id.into(), mutation, occurrence.into())
        })
    }

    fn validates(&self) -> bool {
        unsafe { crustacean_validates() != 0 }
    }
}
