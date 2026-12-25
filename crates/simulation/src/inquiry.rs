use std::ffi::c_void;

use crustacean_encryption::{
    inquiry::{
        Halt, Health, Inquiry, KeyRing, KmsRequest, ProxyRequest, Reply, UniqueId, WantedKey,
    },
    key::{CheckValue, CipherKey, DatedKey, DomainId, Grant, KeyAddress, KeyId},
    metadata::Metadata,
};
use crustacean_runtime::host::Operation;
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawOperation, started},
    memory::Items,
};

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawId {
    parts: [u64; 2],
    given: i32,
}

impl RawId {
    pub fn unique_id(self) -> UniqueId {
        UniqueId(self.parts)
    }
}

impl From<RawId> for Option<UniqueId> {
    fn from(id: RawId) -> Self {
        (id.given != 0).then(|| id.unique_id())
    }
}

impl From<Option<UniqueId>> for RawId {
    fn from(id: Option<UniqueId>) -> Self {
        let given = i32::from(id.is_some());
        let UniqueId(parts) = id.unwrap_or(UniqueId([0, 0]));
        Self { parts, given }
    }
}

#[repr(C)]
pub struct RawWantedKey {
    domain: i64,
    key: u64,
    domain_given: i32,
}

impl From<&KeyAddress> for RawWantedKey {
    fn from(address: &KeyAddress) -> Self {
        Self {
            domain: address.domain.0,
            key: address.key.0,
            domain_given: 1,
        }
    }
}

impl From<&RawWantedKey> for KeyAddress {
    fn from(wanted: &RawWantedKey) -> Self {
        Self {
            domain: DomainId(wanted.domain),
            key: KeyId(wanted.key),
        }
    }
}

impl From<&RawWantedKey> for DomainId {
    fn from(wanted: &RawWantedKey) -> Self {
        Self(wanted.domain)
    }
}

impl From<&RawWantedKey> for WantedKey {
    fn from(wanted: &RawWantedKey) -> Self {
        Self {
            domain: (wanted.domain_given != 0).then_some(DomainId(wanted.domain)),
            key: KeyId(wanted.key),
        }
    }
}

#[repr(C)]
struct RawDatedKey {
    domain: i64,
    key: u64,
    secret: Items<u8>,
    refresh_at: i64,
    expire_at: i64,
    check: u32,
}

impl From<&DatedKey> for RawDatedKey {
    fn from(dated: &DatedKey) -> Self {
        Self {
            domain: dated.key.address.domain.0,
            key: dated.key.address.key.0,
            secret: Items::from(dated.key.secret.as_ref()),
            refresh_at: dated.validity.refresh_at,
            expire_at: dated.validity.expire_at,
            check: dated.key.check.0,
        }
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
struct RawInterval {
    seconds: i64,
    given: i32,
}

impl From<RawInterval> for Option<i64> {
    fn from(interval: RawInterval) -> Self {
        (interval.given != 0).then_some(interval.seconds)
    }
}

impl From<Option<i64>> for RawInterval {
    fn from(seconds: Option<i64>) -> Self {
        Self {
            seconds: seconds.unwrap_or(0),
            given: i32::from(seconds.is_some()),
        }
    }
}

#[repr(C)]
pub struct RawGrant {
    domain: i64,
    key: u64,
    secret: Items<u8>,
    refresh_after: RawInterval,
    expire_after: RawInterval,
    check: u32,
}

impl From<&Grant> for RawGrant {
    fn from(grant: &Grant) -> Self {
        Self {
            domain: grant.key.address.domain.0,
            key: grant.key.address.key.0,
            secret: Items::from(grant.key.secret.as_ref()),
            refresh_after: grant.refresh_after.into(),
            expire_after: grant.expire_after.into(),
            check: grant.key.check.0,
        }
    }
}

impl RawGrant {
    unsafe fn to_grant(&self) -> Grant {
        Grant {
            key: CipherKey {
                address: KeyAddress {
                    domain: DomainId(self.domain),
                    key: KeyId(self.key),
                },
                secret: unsafe { self.secret.to_bytes() },
                check: CheckValue(self.check),
            },
            refresh_after: self.refresh_after.into(),
            expire_after: self.expire_after.into(),
        }
    }
}

#[repr(C)]
pub struct RawMetadata {
    domain: i64,
    base: Items<u8>,
    partitions: Items<Items<u8>>,
    refresh_at: f64,
    expire_at: f64,
    base_given: i32,
}

impl RawMetadata {
    unsafe fn to_metadata(&self) -> Metadata {
        let partitions = unsafe { self.partitions.as_slice() };
        Metadata {
            domain: DomainId(self.domain),
            base: (self.base_given != 0).then(|| unsafe { self.base.to_bytes() }),
            partitions: partitions
                .iter()
                .map(|partition| unsafe { partition.to_bytes() })
                .collect(),
            refresh_at: self.refresh_at,
            expire_at: self.expire_at,
        }
    }
}

pub struct Outline<'a> {
    metadata: &'a Metadata,
    partitions: Vec<Items<u8>>,
}

impl<'a> From<&'a Metadata> for Outline<'a> {
    fn from(metadata: &'a Metadata) -> Self {
        Self {
            metadata,
            partitions: metadata
                .partitions
                .iter()
                .map(|partition| Items::from(partition.as_ref()))
                .collect(),
        }
    }
}

impl From<&Outline<'_>> for RawMetadata {
    fn from(outline: &Outline<'_>) -> Self {
        let base = outline.metadata.base.as_deref();
        Self {
            domain: outline.metadata.domain.0,
            base: Items::from(base.unwrap_or_default()),
            partitions: Items::from(outline.partitions.as_slice()),
            refresh_at: outline.metadata.refresh_at,
            expire_at: outline.metadata.expire_at,
            base_given: i32::from(base.is_some()),
        }
    }
}

#[repr(C)]
struct RawHealth {
    updated: f64,
    kms: i32,
    proxy: i32,
}

impl From<Health> for RawHealth {
    fn from(health: Health) -> Self {
        Self {
            updated: health.updated,
            kms: health.kms.into(),
            proxy: health.proxy.into(),
        }
    }
}

#[repr(C)]
struct RawView {
    kind: u32,
    trace: RawId,
    wanted: Items<RawWantedKey>,
}

pub type RawInquiry = c_void;

unsafe extern "C-unwind" {
    fn crustacean_cipher_inquiry_view(inquiry: *const RawInquiry) -> RawView;
    fn crustacean_cipher_inquiry_drop(inquiry: *const RawInquiry);
    fn crustacean_cipher_inquiry_answer_keys(
        inquiry: *const RawInquiry,
        keys: Items<RawDatedKey>,
        hits: usize,
    );
    fn crustacean_cipher_inquiry_answer_grants(inquiry: *const RawInquiry, grants: Items<RawGrant>);
    fn crustacean_cipher_inquiry_answer_metadata(
        inquiry: *const RawInquiry,
        items: Items<RawMetadata>,
    );
    fn crustacean_cipher_inquiry_answer_health(inquiry: *const RawInquiry, health: RawHealth);
    fn crustacean_cipher_inquiry_acknowledge(inquiry: *const RawInquiry);
    fn crustacean_cipher_inquiry_refuse(inquiry: *const RawInquiry, fault: Outcome);
    fn crustacean_cipher_grants_view(grants: *const c_void) -> Items<RawGrant>;
    fn crustacean_cipher_grants_drop(grants: *const c_void);
    fn crustacean_cipher_metadata_view(items: *const c_void) -> Items<RawMetadata>;
    fn crustacean_cipher_metadata_drop(items: *const c_void);
}

pub struct Received(*const RawInquiry);

impl Received {
    pub fn new(inquiry: *const RawInquiry) -> Self {
        Self(inquiry)
    }

    fn view(&self) -> RawView {
        unsafe { crustacean_cipher_inquiry_view(self.0) }
    }

    fn reply<T: 'static>(self, answer: impl FnOnce(&Self, T) + 'static) -> Reply<T> {
        Reply::through(move |outcome| match outcome {
            Ok(value) => answer(&self, value),
            Err(fault) => unsafe { crustacean_cipher_inquiry_refuse(self.0, Outcome::from(fault)) },
        })
    }

    fn inquiry<T, R: 'static>(self, answer: impl FnOnce(&Self, R) + 'static) -> Inquiry<T, R>
    where
        T: for<'a> From<&'a RawWantedKey>,
    {
        let view = self.view();
        Inquiry {
            wanted: unsafe { view.wanted.as_slice() }
                .iter()
                .map(T::from)
                .collect(),
            trace: view.trace.into(),
            reply: self.reply(answer),
        }
    }

    fn answer_keys(&self, ring: KeyRing) {
        let keys: Vec<RawDatedKey> = ring.keys.iter().map(RawDatedKey::from).collect();
        unsafe {
            crustacean_cipher_inquiry_answer_keys(self.0, Items::from(keys.as_slice()), ring.hits);
        }
    }

    fn answer_grants(&self, grants: Vec<Grant>) {
        let grants: Vec<RawGrant> = grants.iter().map(RawGrant::from).collect();
        unsafe { crustacean_cipher_inquiry_answer_grants(self.0, Items::from(grants.as_slice())) };
    }

    fn answer_metadata(&self, items: Vec<Metadata>) {
        let outlines: Vec<Outline<'_>> = items.iter().map(Outline::from).collect();
        let items: Vec<RawMetadata> = outlines.iter().map(RawMetadata::from).collect();
        unsafe { crustacean_cipher_inquiry_answer_metadata(self.0, Items::from(items.as_slice())) };
    }

    fn answer_health(&self, health: Health) {
        unsafe { crustacean_cipher_inquiry_answer_health(self.0, RawHealth::from(health)) };
    }

    fn acknowledge(&self) {
        unsafe { crustacean_cipher_inquiry_acknowledge(self.0) };
    }
}

impl Drop for Received {
    fn drop(&mut self) {
        unsafe { crustacean_cipher_inquiry_drop(self.0) };
    }
}

impl From<Received> for ProxyRequest {
    fn from(received: Received) -> Self {
        let view = received.view();
        match view.kind {
            0 => Self::KnownKeys(received.inquiry(Received::answer_keys)),
            1 => Self::LatestKeys(received.inquiry(Received::answer_keys)),
            2 => Self::Metadata(received.inquiry(Received::answer_metadata)),
            3 => Self::Halt(Halt {
                requester: view.trace.unique_id(),
                reply: received.reply(|received, ()| received.acknowledge()),
            }),
            _ => Self::Health(received.reply(Received::answer_health)),
        }
    }
}

impl From<Received> for KmsRequest {
    fn from(received: Received) -> Self {
        match received.view().kind {
            5 => Self::KnownKeys(received.inquiry(Received::answer_grants)),
            6 => Self::LatestKeys(received.inquiry(Received::answer_grants)),
            _ => Self::Metadata(received.inquiry(Received::answer_metadata)),
        }
    }
}

pub fn received<T: From<Received> + 'static>(operation: *mut RawOperation) -> Operation<T> {
    started(operation)
        .map_ok(|inquiry| T::from(Received::new(inquiry as *const RawInquiry)))
        .boxed_local()
}

struct Grants(*const c_void);

impl Grants {
    fn to_vec(&self) -> Vec<Grant> {
        let view = unsafe { crustacean_cipher_grants_view(self.0) };
        unsafe { view.as_slice() }
            .iter()
            .map(|grant| unsafe { grant.to_grant() })
            .collect()
    }
}

impl Drop for Grants {
    fn drop(&mut self) {
        unsafe { crustacean_cipher_grants_drop(self.0) };
    }
}

pub fn granted(operation: *mut RawOperation) -> Operation<Vec<Grant>> {
    started(operation)
        .map_ok(|grants| Grants(grants as *const c_void).to_vec())
        .boxed_local()
}

pub struct MetadataList(*const c_void);

impl MetadataList {
    pub fn received(items: *const c_void) -> Self {
        Self(items)
    }

    pub fn to_vec(&self) -> Vec<Metadata> {
        let view = unsafe { crustacean_cipher_metadata_view(self.0) };
        unsafe { view.as_slice() }
            .iter()
            .map(|metadata| unsafe { metadata.to_metadata() })
            .collect()
    }
}

impl Drop for MetadataList {
    fn drop(&mut self) {
        unsafe { crustacean_cipher_metadata_drop(self.0) };
    }
}

pub fn described(operation: *mut RawOperation) -> Operation<Vec<Metadata>> {
    started(operation)
        .map_ok(|items| MetadataList::received(items as *const c_void).to_vec())
        .boxed_local()
}
