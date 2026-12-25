use crustacean_exported::exported;
use std::ffi::c_void;

use crustacean_encryption::{
    inquiry::{KmsRequest, UniqueId},
    key::{CheckValue, DomainId, KeyId},
    metadata::Metadata,
    simulated::{Locations, Pace, SimulatedKms, Vault, VaultKey},
};
use crustacean_runtime::host::Operation;

use crate::{
    flow::{RawCompletion, RawOperation},
    host::FlowHost,
    inquiry::{MetadataList, RawId, received},
    memory::Items,
};

#[repr(C)]
struct RawVaultKey {
    id: u64,
    secret: Items<u8>,
    check: u32,
    found: i32,
}

impl RawVaultKey {
    unsafe fn to_key(&self) -> Option<VaultKey> {
        (self.found != 0).then(|| VaultKey {
            id: KeyId(self.id),
            secret: unsafe { self.secret.to_bytes() },
            check: CheckValue(self.check),
        })
    }
}

type RawClients = c_void;

unsafe extern "C-unwind" {
    fn crustacean_kms_drop(clients: *mut RawClients);
    fn crustacean_kms_next(clients: *const RawClients) -> *mut RawOperation;
    fn crustacean_kms_key(key: u64) -> RawVaultKey;
    fn crustacean_kms_key_of(domain: i64) -> RawVaultKey;
    fn crustacean_kms_invent_metadata(domain: i64) -> *const c_void;
    fn crustacean_kms_hurried() -> i32;
}

thread_local! {
    static LOCATIONS: Locations = Locations::default();
}

struct FlowVault(*mut RawClients);

impl Vault for FlowVault {
    fn next_request(&self) -> Operation<KmsRequest> {
        received(unsafe { crustacean_kms_next(self.0) })
    }

    fn key(&self, key: KeyId) -> Option<VaultKey> {
        unsafe { crustacean_kms_key(key.0).to_key() }
    }

    fn key_of(&self, domain: DomainId) -> Option<VaultKey> {
        unsafe { crustacean_kms_key_of(domain.0).to_key() }
    }

    fn invent_metadata(&self, domain: DomainId) -> Metadata {
        MetadataList::received(unsafe { crustacean_kms_invent_metadata(domain.0) })
            .to_vec()
            .swap_remove(0)
    }

    fn pace(&self) -> Pace {
        match unsafe { crustacean_kms_hurried() } {
            0 => Pace::Normal,
            _ => Pace::Hurried,
        }
    }
}

impl Drop for FlowVault {
    fn drop(&mut self) {
        unsafe { crustacean_kms_drop(self.0) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_simulated_kms_serve(
    clients: *mut RawClients,
    id: RawId,
    lifetime: i64,
    completion: RawCompletion,
) -> u64 {
    let UniqueId(id) = id.unique_id();
    let locations = LOCATIONS.with(Locations::clone);
    let kms = SimulatedKms::new(FlowHost { id }, FlowVault(clients), locations, lifetime);
    completion.run(kms.serve())
}
