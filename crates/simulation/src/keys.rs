use crustacean_exported::exported;
use std::ffi::c_void;

use crustacean_encryption::{
    inquiry::{ProxyRequest, UniqueId},
    key::{CheckValue, DomainId, Grant, KeyAddress},
    metadata::Metadata,
    proxy::{Duty, KeyProxy, Lookup, Port, Settings, Tally},
};
use crustacean_runtime::{event::Length, fault::Fault, host::Operation};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    inquiry::{RawId, RawWantedKey, described, granted, received},
    memory::Items,
};

type RawPort = c_void;

unsafe extern "C-unwind" {
    fn crustacean_cipher_check_value(secret: Items<u8>, check: *mut u32) -> Outcome;
    fn crustacean_cipher_unique_id() -> RawId;
    fn crustacean_key_port_drop(port: *mut RawPort);
    fn crustacean_key_port_next(port: *const RawPort) -> *mut RawOperation;
    fn crustacean_key_port_companions(port: *mut RawPort) -> *mut RawOperation;
    fn crustacean_key_port_known_keys(
        port: *const RawPort,
        wanted: Items<RawWantedKey>,
        trace: RawId,
    ) -> *mut RawOperation;
    fn crustacean_key_port_latest_keys(
        port: *const RawPort,
        wanted: Items<DomainId>,
        trace: RawId,
    ) -> *mut RawOperation;
    fn crustacean_key_port_metadata(
        port: *const RawPort,
        wanted: Items<DomainId>,
        trace: RawId,
    ) -> *mut RawOperation;
    fn crustacean_key_port_count(port: *mut RawPort, tally: u32, amount: i64);
    fn crustacean_key_port_time(port: *mut RawPort, lookup: u32, seconds: f64);
}

pub fn check_value(secret: &[u8]) -> Result<CheckValue, Fault> {
    let mut check = 0;
    let computed = unsafe { crustacean_cipher_check_value(Items::from(secret), &mut check) };
    computed.finished().map(|()| CheckValue(check))
}

pub fn unique_id() -> UniqueId {
    unsafe { crustacean_cipher_unique_id() }.unique_id()
}

struct FlowPort(*mut RawPort);

impl Port for FlowPort {
    fn next_request(&self) -> Operation<ProxyRequest> {
        received(unsafe { crustacean_key_port_next(self.0) })
    }

    fn companions(&self) -> Operation<()> {
        finished(unsafe { crustacean_key_port_companions(self.0) })
    }

    fn known_keys(&self, wanted: &[KeyAddress], trace: Option<UniqueId>) -> Operation<Vec<Grant>> {
        let wanted: Vec<RawWantedKey> = wanted.iter().map(RawWantedKey::from).collect();
        let wanted = Items::from(wanted.as_slice());
        granted(unsafe { crustacean_key_port_known_keys(self.0, wanted, trace.into()) })
    }

    fn latest_keys(&self, wanted: &[DomainId], trace: Option<UniqueId>) -> Operation<Vec<Grant>> {
        let wanted = Items::from(wanted);
        granted(unsafe { crustacean_key_port_latest_keys(self.0, wanted, trace.into()) })
    }

    fn metadata(&self, wanted: &[DomainId], trace: Option<UniqueId>) -> Operation<Vec<Metadata>> {
        let wanted = Items::from(wanted);
        described(unsafe { crustacean_key_port_metadata(self.0, wanted, trace.into()) })
    }

    fn check_value(&self, secret: &[u8]) -> Result<CheckValue, Fault> {
        check_value(secret)
    }

    fn unique_id(&self) -> UniqueId {
        unique_id()
    }

    fn count(&self, tally: Tally, amount: usize) {
        unsafe { crustacean_key_port_count(self.0, tally as u32, amount as i64) };
    }

    fn time(&self, lookup: Lookup, seconds: f64) {
        unsafe { crustacean_key_port_time(self.0, lookup as u32, seconds) };
    }
}

impl Drop for FlowPort {
    fn drop(&mut self) {
        unsafe { crustacean_key_port_drop(self.0) };
    }
}

#[repr(C)]
pub struct ProxySettings {
    id: RawId,
    kms: RawId,
    key_lifetime: i64,
    key_refresh_interval: i64,
    health_interval: i64,
    health_timeout: f64,
    metadata_lifetime: i64,
    metadata_refresh_interval: i64,
    encrypted: i32,
    metadata_served: i32,
    longest_event: i32,
}

impl From<ProxySettings> for Settings {
    fn from(raw: ProxySettings) -> Self {
        Self {
            id: raw.id.unique_id(),
            kms: raw.kms.unique_id(),
            duty: match (raw.encrypted, raw.metadata_served) {
                (0, 0) => Duty::Nothing,
                (0, _) => Duty::MetadataOnly,
                _ => Duty::KeysAndMetadata,
            },
            key_lifetime: raw.key_lifetime,
            key_refresh_interval: raw.key_refresh_interval,
            health_interval: raw.health_interval,
            health_timeout: raw.health_timeout,
            metadata_lifetime: raw.metadata_lifetime,
            metadata_refresh_interval: raw.metadata_refresh_interval,
            longest_event: Length::UpTo(raw.longest_event),
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_key_proxy_serve(
    port: *mut RawPort,
    settings: ProxySettings,
    completion: RawCompletion,
) -> u64 {
    let settings = Settings::from(settings);
    let UniqueId(id) = settings.id;
    completion.run(KeyProxy::new(FlowHost { id }, FlowPort(port), settings).serve())
}
