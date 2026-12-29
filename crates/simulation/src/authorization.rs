use std::ffi::c_void;

use crustacean_authorization::{
    cache::{Audited, Auditing, Cache, Post, Verdict, Verifier},
    keys::{Key, KeySet, Registrar, Visibility},
    token::Algorithm,
    transcript::Dialect,
};
use crustacean_core::address::Address;
use crustacean_exported::exported;
use crustacean_runtime::{
    event::{Detail, Event},
    fault::Fault,
    host::{Host, Hosted},
};

use crate::{
    host::{FlowHost, FlowNote, RawNote},
    management::OFFICE,
    memory::{Collector, Items, RawAnswer, amount, flagged, written},
    warden::RawAddress,
};

const FACTORED: i32 = 1;
const CURVED: i32 = 2;

type RawPublicKey = c_void;

#[repr(C)]
struct RawNamedKey {
    name: Items<u8>,
    encoded: Items<u8>,
    secret: i32,
}

unsafe extern "C-unwind" {
    fn crustacean_authority_peer() -> RawAddress;
    fn crustacean_authority_key(name: Items<u8>) -> *mut RawPublicKey;
    fn crustacean_authority_key_drop(key: *mut RawPublicKey);
    fn crustacean_authority_key_family(key: *const RawPublicKey) -> i32;
    fn crustacean_authority_key_verify(
        key: *const RawPublicKey,
        input: Items<u8>,
        signature: Items<u8>,
    ) -> RawAnswer;
    fn crustacean_authority_auditing() -> f64;
    fn crustacean_authority_audit(kind: i32) -> *mut RawNote;
    fn crustacean_authority_check(
        secret: i32,
        key: Items<u8>,
        explanation: Collector<Items<u8>>,
    ) -> i32;
}

struct FlowPublicKey(*mut RawPublicKey);

impl Drop for FlowPublicKey {
    fn drop(&mut self) {
        unsafe { crustacean_authority_key_drop(self.0) };
    }
}

impl Verifier for FlowPublicKey {
    fn algorithm(&self) -> Option<Algorithm> {
        match unsafe { crustacean_authority_key_family(self.0) } {
            FACTORED => Some(Algorithm::Factored),
            CURVED => Some(Algorithm::Curved),
            _ => None,
        }
    }

    fn verify(&self, input: &[u8], signature: &[u8]) -> Result<Verdict, Fault> {
        let [input, signature] = [input, signature].map(Items::from);
        unsafe { crustacean_authority_key_verify(self.0, input, signature) }
            .decide(Verdict::Granted, Verdict::Refused)
    }
}

struct FlowPost;

impl FlowPost {
    fn host(&self) -> &'static FlowHost {
        OFFICE.host()
    }
}

impl Post for FlowPost {
    type Key = FlowPublicKey;

    fn peer(&self) -> Address {
        unsafe { crustacean_authority_peer() }.into()
    }

    fn timer(&self) -> f64 {
        self.host().timer()
    }

    fn key(&self, name: &[u8]) -> Option<FlowPublicKey> {
        let key = unsafe { crustacean_authority_key(Items::from(name)) };
        (!key.is_null()).then(|| FlowPublicKey(key))
    }

    fn auditing(&self) -> Auditing {
        match unsafe { crustacean_authority_auditing() } {
            ..0.0 => Auditing::Disabled,
            seconds => Auditing::Every(seconds),
        }
    }

    fn report(&self, event: Event) {
        self.host().report(event);
    }

    fn audit(&self, kind: Audited, details: &[Detail]) {
        let mut note = FlowNote::from(unsafe { crustacean_authority_audit(kind as i32) });
        details
            .iter()
            .cloned()
            .for_each(|detail| note.write(detail));
    }
}

impl Registrar for FlowPost {
    fn report(&self, event: Event) {
        self.host().report(event);
    }

    fn check(&self, key: &Key) -> Result<(), String> {
        let secret = i32::from(key.visibility == Visibility::Secret);
        let mut sound = 0;
        let explanation = written(|explanation| {
            let encoded = Items::from(key.encoded.as_slice());
            sound = unsafe { crustacean_authority_check(secret, encoded, explanation) };
        });
        flagged(sound, Ok(()), Err(explanation))
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_authority_open(capacity: i64) -> *mut Cache {
    Box::into_raw(Box::new(Cache::new(usize::try_from(capacity).unwrap_or(0))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_authority_close(cache: *mut Cache) {
    drop(unsafe { Box::from_raw(cache) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_authority_validate(
    cache: &mut Cache,
    tenant: i64,
    token: Items<u8>,
    granted: &mut i32,
) -> i32 {
    cache
        .validate(&FlowPost, tenant, unsafe { token.as_slice() })
        .map_or_else(
            |fault| fault.code.0,
            |verdict| {
                *granted = i32::from(verdict == Verdict::Granted);
                0
            },
        )
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_authority_read(
    text: Items<u8>,
    uses: Items<Items<u8>>,
    keys: Collector<RawNamedKey>,
) -> i32 {
    let uses: Vec<&[u8]> = unsafe { uses.as_slice() }
        .iter()
        .map(|allowed| unsafe { allowed.as_slice() })
        .collect();
    let set = KeySet::read(unsafe { text.as_slice() }, &uses, &FlowPost);
    let sound = i32::from(set.is_ok());
    let set = set.unwrap_or_default();
    keys.extend(set.iter().map(|(name, key)| RawNamedKey {
        name: Items::from(name.as_slice()),
        encoded: Items::from(key.encoded.as_slice()),
        secret: i32::from(key.visibility == Visibility::Secret),
    }));
    sound
}

#[derive(Clone, Copy)]
#[repr(i32)]
#[allow(dead_code)]
pub enum RawDialect {
    Standard,
    Link,
}

impl From<RawDialect> for Dialect {
    fn from(dialect: RawDialect) -> Self {
        match dialect {
            RawDialect::Standard => Self::Standard,
            RawDialect::Link => Self::Link,
        }
    }
}

unsafe fn put(contents: &[u8], place: *mut u8) -> i32 {
    unsafe { place.copy_from_nonoverlapping(contents.as_ptr(), contents.len()) };
    contents.len() as i32
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_transcript_encode(
    dialect: RawDialect,
    plain: Items<u8>,
    code: *mut u8,
) -> i32 {
    let encoded = Dialect::from(dialect).encode(unsafe { plain.as_slice() });
    unsafe { put(encoded.as_bytes(), code) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_transcript_decode(
    dialect: RawDialect,
    code: Items<u8>,
    plain: *mut u8,
) -> i32 {
    Dialect::from(dialect)
        .decode(unsafe { code.as_slice() })
        .map_or(-1, |decoded| unsafe { put(&decoded, plain) })
}

#[exported]
pub extern "C-unwind" fn crustacean_transcript_encoded_length(
    dialect: RawDialect,
    plain: i32,
) -> i32 {
    Dialect::from(dialect).encoded_length(amount(plain)) as i32
}

#[exported]
pub extern "C-unwind" fn crustacean_transcript_decoded_length(
    dialect: RawDialect,
    code: i32,
) -> i32 {
    Dialect::from(dialect)
        .decoded_length(amount(code))
        .map_or(-1, |length| length as i32)
}
