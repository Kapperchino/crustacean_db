use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_cipher::{
    fetching::{Answer, KeyDesk, Kind, Presence, known_keys, latest_keys},
    key::{Details, Salt},
};
use crustacean_encryption::{
    inquiry::UniqueId,
    key::{CheckValue, CipherKey, DatedKey, DomainId, KeyAddress, KeyId, Validity},
};
use crustacean_exported::exported;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, Text, finished, started},
    host::FlowHost,
    memory::Items,
};

type RawDesk = c_void;
type RawKey = c_void;
type RawCiphers = c_void;

const NOWHERE: FlowHost = FlowHost { id: [0, 0] };

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawWanted {
    domain: i64,
    key: u64,
    salt: u64,
}

#[repr(C)]
struct RawBase {
    domain: i64,
    key: u64,
    secret: Items<u8>,
    refresh_at: i64,
    expire_at: i64,
    check: u32,
}

unsafe extern "C-unwind" {
    fn crustacean_key_desk_drop(desk: *mut RawDesk);
    fn crustacean_key_desk_available(desk: *const RawDesk) -> i32;
    fn crustacean_key_desk_proxy(desk: *const RawDesk, id: *mut u64) -> i32;
    fn crustacean_key_desk_changed(desk: *const RawDesk) -> *mut RawOperation;
    fn crustacean_key_desk_usage(desk: *const RawDesk) -> *mut c_void;
    fn crustacean_key_desk_latest(domain: i64) -> *mut RawKey;
    fn crustacean_key_desk_known(wanted: RawWanted) -> *mut RawKey;
    fn crustacean_key_desk_ask_latest(
        desk: *const RawDesk,
        domains: Items<i64>,
    ) -> *mut RawOperation;
    fn crustacean_key_desk_ask_known(
        desk: *const RawDesk,
        wanted: Items<RawWanted>,
    ) -> *mut RawOperation;
    fn crustacean_base_ciphers_refusal(ciphers: *const RawCiphers) -> Outcome;
    fn crustacean_base_ciphers_view(ciphers: *const RawCiphers) -> Items<RawBase>;
    fn crustacean_base_ciphers_drop(ciphers: *mut RawCiphers);
    fn crustacean_key_desk_keep_latest(base: *const RawBase) -> Outcome;
    fn crustacean_key_desk_keep_known(base: *const RawBase, salt: u64) -> Outcome;
    fn crustacean_key_desk_withholds(desk: *const RawDesk, domain: i64) -> i32;
    fn crustacean_key_desk_measure(desk: *const RawDesk, known: u32, seconds: f64);
    fn crustacean_cipher_key_share(key: *mut RawKey) -> *mut RawKey;
    fn crustacean_cipher_key_release(key: *mut RawKey);
}

pub struct FlowKey(*mut RawKey);

impl Clone for FlowKey {
    fn clone(&self) -> Self {
        Self(unsafe { crustacean_cipher_key_share(self.0) })
    }
}

impl Drop for FlowKey {
    fn drop(&mut self) {
        unsafe { crustacean_cipher_key_release(self.0) };
    }
}

impl FlowKey {
    fn received(key: *mut RawKey) -> Option<Self> {
        (!key.is_null()).then(|| Self(key))
    }

    fn kept(outcome: Outcome) -> Result<Self, Fault> {
        Self::received(outcome.result()? as *mut RawKey)
            .ok_or_else(|| Fault::violated("a kept cipher key is valid"))
    }

    fn released(self) -> [u8; 8] {
        let handle = self.0 as u64;
        std::mem::forget(self);
        handle.to_ne_bytes()
    }
}

struct OwnedDesk(*mut RawDesk);

impl Drop for OwnedDesk {
    fn drop(&mut self) {
        unsafe { crustacean_key_desk_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowKeyDesk(Rc<OwnedDesk>);

impl FlowKeyDesk {
    fn raw(&self) -> *const RawDesk {
        self.0.0
    }
}

impl Hosted for FlowKeyDesk {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &NOWHERE
    }
}

impl RawBase {
    unsafe fn to_dated(&self) -> DatedKey {
        DatedKey {
            key: CipherKey {
                address: KeyAddress {
                    domain: DomainId(self.domain),
                    key: KeyId(self.key),
                },
                secret: unsafe { self.secret.to_bytes() },
                check: CheckValue(self.check),
            },
            validity: Validity {
                refresh_at: self.refresh_at,
                expire_at: self.expire_at,
            },
        }
    }
}

impl From<&DatedKey> for RawBase {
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

fn answered(operation: *mut RawOperation) -> Operation<Answer> {
    started(operation)
        .map_ok(|ciphers| {
            let ciphers = ciphers as *mut RawCiphers;
            let answer = match unsafe { crustacean_base_ciphers_refusal(ciphers) }.finished() {
                Err(fault) => Answer::Refused(fault),
                Ok(()) => {
                    let view = unsafe { crustacean_base_ciphers_view(ciphers) };
                    let bases = unsafe { view.as_slice() }.iter();
                    Answer::Keys(bases.map(|base| unsafe { base.to_dated() }).collect())
                }
            };
            unsafe { crustacean_base_ciphers_drop(ciphers) };
            answer
        })
        .boxed_local()
}

impl KeyDesk for FlowKeyDesk {
    type Key = FlowKey;

    fn presence(&self) -> Presence {
        match unsafe { crustacean_key_desk_available(self.raw()) } {
            0 => Presence::Unavailable,
            _ => Presence::Available,
        }
    }

    fn proxy(&self) -> Option<UniqueId> {
        let mut id = [0; 2];
        let present = unsafe { crustacean_key_desk_proxy(self.raw(), id.as_mut_ptr()) };
        (present != 0).then_some(UniqueId(id))
    }

    fn changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_key_desk_changed(self.raw()) })
    }

    fn usage(&self) -> String {
        let usage = Text::received(unsafe { crustacean_key_desk_usage(self.raw()) });
        String::from_utf8_lossy(&usage.to_vec()).into_owned()
    }

    fn latest(&self, domain: DomainId) -> Option<FlowKey> {
        FlowKey::received(unsafe { crustacean_key_desk_latest(domain.0) })
    }

    fn known(&self, details: Details) -> Option<FlowKey> {
        let wanted = RawWanted {
            domain: details.domain.0,
            key: details.key.0,
            salt: details.salt.0,
        };
        FlowKey::received(unsafe { crustacean_key_desk_known(wanted) })
    }

    fn ask_latest(&self, domains: &[DomainId]) -> Operation<Answer> {
        let domains: Vec<i64> = domains.iter().map(|domain| domain.0).collect();
        answered(unsafe { crustacean_key_desk_ask_latest(self.raw(), Items::from(&domains[..])) })
    }

    fn ask_known(&self, keys: &[KeyAddress]) -> Operation<Answer> {
        let wanted: Vec<RawWanted> = keys
            .iter()
            .map(|address| RawWanted {
                domain: address.domain.0,
                key: address.key.0,
                salt: Salt::INVALID.0,
            })
            .collect();
        answered(unsafe { crustacean_key_desk_ask_known(self.raw(), Items::from(&wanted[..])) })
    }

    fn keep_latest(&self, key: &DatedKey) -> Result<FlowKey, Fault> {
        FlowKey::kept(unsafe { crustacean_key_desk_keep_latest(&RawBase::from(key)) })
    }

    fn keep_known(&self, key: &DatedKey, salt: Salt) -> Result<FlowKey, Fault> {
        FlowKey::kept(unsafe { crustacean_key_desk_keep_known(&RawBase::from(key), salt.0) })
    }

    fn withholds(&self, domain: DomainId) -> bool {
        unsafe { crustacean_key_desk_withholds(self.raw(), domain.0) != 0 }
    }

    fn measure(&self, kind: Kind, seconds: f64) {
        unsafe { crustacean_key_desk_measure(self.raw(), kind as u32, seconds) };
    }
}

fn handles(keys: Vec<FlowKey>) -> Bytes {
    keys.into_iter().flat_map(FlowKey::released).collect()
}

fn opened(desk: *mut RawDesk) -> FlowKeyDesk {
    FlowKeyDesk(Rc::new(OwnedDesk(desk)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cipher_keys_latest(
    desk: *mut RawDesk,
    domains: Items<i64>,
    completion: RawCompletion,
) -> u64 {
    let domains = unsafe { domains.as_slice() }.iter().copied().map(DomainId);
    completion.run(latest_keys(opened(desk), domains.collect()).map_ok(handles))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cipher_keys_known(
    desk: *mut RawDesk,
    wanted: Items<RawWanted>,
    completion: RawCompletion,
) -> u64 {
    let wanted = unsafe { wanted.as_slice() }.iter().map(|wanted| Details {
        domain: DomainId(wanted.domain),
        key: KeyId(wanted.key),
        salt: Salt(wanted.salt),
    });
    completion.run(known_keys(opened(desk), wanted.collect()).map_ok(handles))
}
