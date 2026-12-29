use std::{ffi::c_void, ptr::NonNull};

use crustacean_cipher::{
    digest::{Algorithm, Secret, check_value},
    envelope::{Envelope, EnvelopeBytes},
    header::{Flags, Header, HeaderCheck, Proof, Versions, header_bytes},
    key::{Details, Key, Keys, Salt, Seal, forge},
    stream::Stream,
    vault::{Cipher, Material, Smith, Tally, Vault},
};
use crustacean_encryption::key::{CheckValue, DomainId, KeyId};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Hosted};

use crate::{
    flow::Outcome,
    host::FlowHost,
    management::OFFICE,
    memory::{Collector, Items},
};

type RawCipher = c_void;

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawSeal {
    domain: i64,
    key: u64,
    salt: u64,
    check: u32,
}

impl RawSeal {
    pub fn wanted(details: Details) -> Self {
        Self::from(Seal {
            details,
            check: CheckValue(0),
        })
    }
}

impl From<RawSeal> for Seal {
    fn from(seal: RawSeal) -> Self {
        Self {
            details: Details {
                domain: DomainId(seal.domain),
                key: KeyId(seal.key),
                salt: Salt(seal.salt),
            },
            check: CheckValue(seal.check),
        }
    }
}

impl From<Seal> for RawSeal {
    fn from(seal: Seal) -> Self {
        Self {
            domain: seal.details.domain.0,
            key: seal.details.key.0,
            salt: seal.details.salt.0,
            check: seal.check.0,
        }
    }
}

#[repr(C)]
pub struct RawKey {
    seal: RawSeal,
    secret: *const Secret,
}

impl RawKey {
    unsafe fn open(&self) -> Option<Key<'_>> {
        unsafe { self.secret.as_ref() }.map(|secret| Key {
            seal: self.seal.into(),
            secret,
        })
    }
}

#[repr(C)]
pub struct RawKeys {
    text: RawKey,
    header: RawKey,
}

impl RawKeys {
    unsafe fn open(&self) -> Result<Keys<'_>, Fault> {
        let text = unsafe { self.text.open() };
        Ok(Keys {
            text: text.ok_or_else(|| Fault::violated("a text has a key"))?,
            header: unsafe { self.header.open() },
        })
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawFlags {
    cipher: u8,
    mode: u8,
    algorithm: u8,
}

impl From<RawFlags> for Flags {
    fn from(flags: RawFlags) -> Self {
        Self {
            cipher: flags.cipher,
            mode: flags.mode,
            algorithm: flags.algorithm,
        }
    }
}

#[repr(C)]
pub struct RawVersions {
    flags: i32,
    plain: i32,
    hmac: i32,
    cmac: i32,
}

impl From<&RawVersions> for Versions {
    fn from(versions: &RawVersions) -> Self {
        Self {
            flags: versions.flags,
            plain: versions.plain,
            hmac: versions.hmac,
            cmac: versions.cmac,
        }
    }
}

#[repr(C)]
pub struct RawHeader {
    flags: RawFlags,
    layout: u8,
    version: i32,
    text: RawSeal,
    header: RawSeal,
    vector: [u8; 16],
    token: [u8; 32],
}

impl From<&RawHeader> for Header {
    fn from(header: &RawHeader) -> Self {
        let proof = Algorithm::from_code(header.layout).map(|algorithm| Proof {
            algorithm,
            seal: header.header.into(),
            token: header.token[..algorithm.token_bytes()].to_vec(),
        });
        Self {
            flags: header.flags.into(),
            version: header.version,
            text: header.text.into(),
            vector: header.vector,
            proof,
        }
    }
}

impl RawHeader {
    fn take(&mut self, header: Header) {
        self.version = header.version;
        self.text = header.text.into();
        self.vector = header.vector;
        self.layout = 0;
        header.proof.into_iter().for_each(|proof| {
            self.layout = proof.algorithm as u8;
            self.header = proof.seal.into();
            self.token[..proof.token.len()].copy_from_slice(&proof.token);
        });
    }
}

#[repr(C)]
pub struct RawMaterial {
    seal: RawSeal,
    base: Items<u8>,
    refresh_at: i64,
    expire_at: i64,
}

impl RawMaterial {
    unsafe fn open(&self) -> Material<'_> {
        Material {
            domain: DomainId(self.seal.domain),
            key: KeyId(self.seal.key),
            base: unsafe { self.base.as_slice() },
            check: CheckValue(self.seal.check),
            refresh_at: self.refresh_at,
            expire_at: self.expire_at,
        }
    }
}

impl From<&Material<'_>> for RawMaterial {
    fn from(material: &Material) -> Self {
        Self {
            seal: RawSeal {
                domain: material.domain.0,
                key: material.key.0,
                salt: Salt::INVALID.0,
                check: material.check.0,
            },
            base: Items::from(material.base),
            refresh_at: material.refresh_at,
            expire_at: material.expire_at,
        }
    }
}

#[repr(C)]
struct RawTraits {
    salt: u64,
    base: Items<u8>,
    refresh_at: i64,
    expire_at: i64,
}

unsafe extern "C-unwind" {
    fn crustacean_cipher_forge(material: &RawMaterial) -> Outcome;
    fn crustacean_cipher_forge_salted(material: &RawMaterial) -> Outcome;
    fn crustacean_cipher_retain(cipher: *mut RawCipher);
    fn crustacean_cipher_release(cipher: *mut RawCipher);
    fn crustacean_cipher_erase(cipher: *mut RawCipher);
    fn crustacean_cipher_traits(cipher: *mut RawCipher) -> RawTraits;
    fn crustacean_cipher_tally(tally: i32);
}

pub struct FlowCipher(NonNull<RawCipher>);

impl FlowCipher {
    fn into_raw(self) -> *mut RawCipher {
        let raw = self.0.as_ptr();
        std::mem::forget(self);
        raw
    }

    fn traits(&self) -> RawTraits {
        unsafe { crustacean_cipher_traits(self.0.as_ptr()) }
    }
}

impl Clone for FlowCipher {
    fn clone(&self) -> Self {
        unsafe { crustacean_cipher_retain(self.0.as_ptr()) };
        Self(self.0)
    }
}

impl Drop for FlowCipher {
    fn drop(&mut self) {
        unsafe { crustacean_cipher_release(self.0.as_ptr()) };
    }
}

impl Cipher for FlowCipher {
    fn salt(&self) -> Salt {
        Salt(self.traits().salt)
    }
    fn base(&self) -> &[u8] {
        unsafe { self.traits().base.detached() }
    }
    fn refresh_at(&self) -> i64 {
        self.traits().refresh_at
    }
    fn expire_at(&self) -> i64 {
        self.traits().expire_at
    }
    fn erase(&self) {
        unsafe { crustacean_cipher_erase(self.0.as_ptr()) };
    }
}

struct FlowSmith;

impl Smith for FlowSmith {
    type Cipher = FlowCipher;
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        OFFICE.host()
    }
    fn forge(&self, material: &Material, salt: Option<Salt>) -> Result<FlowCipher, Fault> {
        let mut raw = RawMaterial::from(material);
        let forged = match salt {
            None => unsafe { crustacean_cipher_forge(&raw) },
            Some(salt) => {
                raw.seal.salt = salt.0;
                unsafe { crustacean_cipher_forge_salted(&raw) }
            }
        };
        let forged = NonNull::new(forged.result()? as *mut RawCipher);
        Ok(FlowCipher(forged.expect("a cipher is forged")))
    }
    fn tally(&self, tally: Tally) {
        unsafe { crustacean_cipher_tally(tally as i32) };
    }
}

type FlowVault = Vault<FlowCipher>;

fn found(cipher: Option<FlowCipher>) -> *mut RawCipher {
    cipher.map_or(std::ptr::null_mut(), FlowCipher::into_raw)
}

fn code(result: Result<(), Fault>) -> i32 {
    result.map_or_else(|fault| fault.code.0, |()| 0)
}

fn stored<T>(result: Result<T, Fault>, place: &mut T) -> i32 {
    code(result.map(|value| *place = value))
}

#[exported]
pub extern "C-unwind" fn crustacean_vault_new() -> *mut FlowVault {
    Box::into_raw(Box::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_insert(
    vault: &mut FlowVault,
    material: &RawMaterial,
    cipher: &mut *mut RawCipher,
) -> i32 {
    let kept = vault.insert(&FlowSmith, &unsafe { material.open() }, None);
    stored(kept.map(FlowCipher::into_raw), cipher)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_insert_salted(
    vault: &mut FlowVault,
    material: &RawMaterial,
    cipher: &mut *mut RawCipher,
) -> i32 {
    let salt = Some(Salt(material.seal.salt));
    let kept = vault.insert(&FlowSmith, &unsafe { material.open() }, salt);
    stored(kept.map(FlowCipher::into_raw), cipher)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_latest(
    vault: &mut FlowVault,
    domain: i64,
    cipher: &mut *mut RawCipher,
) -> i32 {
    let latest = vault.latest(&FlowSmith, DomainId(domain));
    stored(latest.map(found), cipher)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_known(
    vault: &mut FlowVault,
    domain: i64,
    key: u64,
    salt: u64,
    cipher: &mut *mut RawCipher,
) -> i32 {
    let known = vault.known(&FlowSmith, DomainId(domain), KeyId(key), Salt(salt));
    stored(known.map(found), cipher)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_every(
    vault: &FlowVault,
    domain: i64,
    ciphers: Collector<*mut RawCipher>,
) {
    let every = vault.every(DomainId(domain));
    ciphers.extend(every.into_iter().map(FlowCipher::into_raw));
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_reset(vault: &mut FlowVault, domain: i64) -> i32 {
    code(vault.reset(OFFICE.host(), DomainId(domain)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_clear(vault: &mut FlowVault) {
    vault.clear(OFFICE.host());
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_size(vault: &FlowVault) -> usize {
    vault.counted()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cipher_derive(
    seal: RawSeal,
    base: Items<u8>,
    secret: &mut Secret,
) -> i32 {
    let base = unsafe { base.as_slice() };
    stored(forge(OFFICE.host(), &seal.into(), base), secret)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cipher_check(base: Items<u8>) -> u32 {
    check_value(unsafe { base.as_slice() }).0
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cipher_confirm_check(
    seal: RawSeal,
    persisted: u32,
) -> i32 {
    code(Seal::from(seal).confirm(OFFICE.host(), CheckValue(persisted)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cipher_confirm_details(
    expected: RawSeal,
    used: RawSeal,
) -> i32 {
    let (expected, used) = (Seal::from(expected), Seal::from(used));
    code(expected.details.confirm(OFFICE.host(), &used.details))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_cipher_token(
    algorithm: u8,
    secret: &Secret,
    parts: Items<Items<u8>>,
    token: *mut u8,
) -> i32 {
    let signed = Algorithm::from_code(algorithm)
        .ok_or_else(|| Fault::violated("a token has an algorithm"))
        .map(|algorithm| {
            let parts = unsafe { parts.as_slice() }.iter();
            let parts = parts.map(|part| unsafe { part.as_slice() });
            algorithm.token(secret, &parts.collect::<Vec<_>>())
        });
    code(signed.map(|signed| unsafe {
        std::ptr::copy_nonoverlapping(signed.as_ptr(), token, signed.len());
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_stream_open(
    secret: &Secret,
    vector: &[u8; 16],
) -> *mut Stream {
    Box::into_raw(Box::new(Stream::new(secret, vector)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_stream_close(stream: *mut Stream) {
    drop(unsafe { Box::from_raw(stream) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_stream_copy(
    stream: &mut Stream,
    source: Items<u8>,
    target: *mut u8,
) -> i32 {
    let source = unsafe { source.as_slice() };
    let target = match source.is_empty() {
        true => &mut [],
        false => unsafe {
            std::ptr::copy_nonoverlapping(source.as_ptr(), target, source.len());
            std::slice::from_raw_parts_mut(target, source.len())
        },
    };
    code(stream.apply(target))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_stream_finish(
    stream: &mut Stream,
    text: *mut u8,
    length: usize,
) -> i32 {
    let text = match length {
        0 => &mut [],
        length => unsafe { std::slice::from_raw_parts_mut(text, length) },
    };
    code(stream.finish(text))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_header_admit_flags(
    versions: &RawVersions,
    version: i32,
) -> i32 {
    code(Versions::from(versions).admit_flags(OFFICE.host(), version))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_header_admit_layout(
    versions: &RawVersions,
    flags: RawFlags,
    version: i32,
) -> i32 {
    code(Versions::from(versions).admit_layout(OFFICE.host(), flags.into(), version))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_header_size(
    flags_version: i32,
    version: i32,
    flags: RawFlags,
    size: &mut usize,
) -> i32 {
    let bytes = header_bytes(OFFICE.host(), flags_version, version, flags.into());
    stored(bytes, size)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_header_seal(
    header: &mut RawHeader,
    keys: &RawKeys,
    ciphertext: Items<u8>,
) -> i32 {
    let ciphertext = unsafe { ciphertext.as_slice() };
    let sealed = unsafe { keys.open() }
        .and_then(|keys| Header::sealed(header.flags.into(), header.vector, &keys, ciphertext));
    code(sealed.map(|sealed| header.take(sealed)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_header_admit(
    header: &RawHeader,
    versions: &RawVersions,
    keys: &RawKeys,
    ciphertext: Items<u8>,
) -> i32 {
    let ciphertext = unsafe { ciphertext.as_slice() };
    let admitted = unsafe { keys.open() }.and_then(|keys| {
        let header = Header::from(header);
        header.admit(OFFICE.host(), &versions.into(), &keys, ciphertext)
    });
    code(admitted)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_header_compare(
    header: &RawHeader,
    versions: &RawVersions,
    text: RawSeal,
    sealed: RawSeal,
    check_given: i32,
    vector: Items<u8>,
) -> i32 {
    let check = crate::memory::flagged(check_given, HeaderCheck::Given, HeaderCheck::Absent);
    let compared = Header::from(header).compare(
        OFFICE.host(),
        &versions.into(),
        &text.into(),
        &sealed.into(),
        check,
        unsafe { vector.as_slice() },
    );
    code(compared)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_envelope_seal(
    flags: RawFlags,
    vector: &[u8; 16],
    keys: &RawKeys,
    ciphertext: Items<u8>,
    envelope: &mut EnvelopeBytes,
) -> i32 {
    let ciphertext = unsafe { ciphertext.as_slice() };
    let sealed = unsafe { keys.open() }
        .and_then(|keys| Envelope::sealed(flags.into(), *vector, &keys, ciphertext));
    stored(sealed.map(EnvelopeBytes::from), envelope)
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_envelope_inspect(
    envelope: &EnvelopeBytes,
    keys: &RawKeys,
) -> i32 {
    let envelope = Envelope::from(*envelope);
    code(unsafe { keys.open() }.and_then(|keys| envelope.inspect(OFFICE.host(), &keys)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_envelope_authenticate(
    envelope: &EnvelopeBytes,
    keys: &RawKeys,
    ciphertext: Items<u8>,
) -> i32 {
    let ciphertext = unsafe { ciphertext.as_slice() };
    let envelope = Envelope::from(*envelope);
    let authentic = unsafe { keys.open() }
        .and_then(|keys| envelope.authenticate(OFFICE.host(), &keys, ciphertext));
    code(authentic)
}
