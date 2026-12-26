use std::{
    cell::{Cell, RefCell},
    ops::Range,
    rc::Rc,
};

use crustacean_cipher::{
    digest::{Algorithm, Secret, check_value, derived},
    envelope::{Envelope, EnvelopeBytes},
    header::{Flags, Header, HeaderCheck, Versions, header_bytes},
    key::{Details, Key, Keys, Salt, Seal, forge},
    stream::Stream,
    vault::{Cipher, Material, Smith, Tally, Vault},
};
use crustacean_core::error::ErrorCode;
use crustacean_encryption::key::{CheckValue, DomainId, KeyId};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use futures::future::LocalBoxFuture;

const BASE: &[u8] = b"base cipher key";
const DOMAIN: DomainId = DomainId(7);
const SECRET: &str = "603deb1015ca71be2b73aef0857d77811f352c073b6108d72d9810a30914dff4";
const BLOCK: &str = "6bc1bee22e409f96e93d7e117393172a";
const VERSIONS: Versions = Versions {
    flags: 1,
    plain: 1,
    hmac: 1,
    cmac: 1,
};

#[derive(Clone, Default)]
struct Bench {
    now: Rc<Cell<f64>>,
    salts: Rc<Cell<u64>>,
    tallies: Rc<RefCell<Vec<Tally>>>,
}

impl Host for Bench {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {
        unreachable!()
    }
    fn now(&self) -> f64 {
        self.now.get()
    }
    fn priority(&self) -> Priority {
        unreachable!()
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        unreachable!()
    }
    fn pause_about(&self, _seconds: f64, _priority: Priority) -> Operation<()> {
        unreachable!()
    }
    fn hand_over(&self, _priority: Priority) -> Operation<()> {
        unreachable!()
    }
    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }
    fn uniform(&self) -> f64 {
        unreachable!()
    }
    fn between(&self, _range: Range<i64>) -> i64 {
        unreachable!()
    }
    fn skewed(&self, _range: Range<i64>) -> i64 {
        unreachable!()
    }
    fn report(&self, _event: Event) {}
}

#[derive(Clone, Debug, PartialEq)]
struct Kept {
    salt: Salt,
    base: Vec<u8>,
    refresh_at: i64,
    expire_at: i64,
}

impl Cipher for Kept {
    fn salt(&self) -> Salt {
        self.salt
    }
    fn base(&self) -> &[u8] {
        &self.base
    }
    fn refresh_at(&self) -> i64 {
        self.refresh_at
    }
    fn expire_at(&self) -> i64 {
        self.expire_at
    }
    fn erase(&self) {}
}

impl Smith for Bench {
    type Cipher = Kept;
    type Host = Self;

    fn host(&self) -> &Self {
        self
    }
    fn forge(&self, material: &Material, salt: Option<Salt>) -> Result<Kept, Fault> {
        let salt = salt.unwrap_or_else(|| {
            self.salts.set(self.salts.get() + 1);
            Salt(self.salts.get())
        });
        let seal = Seal {
            details: Details {
                domain: material.domain,
                key: material.key,
                salt,
            },
            check: material.check,
        };
        forge(self, &seal, material.base)?;
        Ok(Kept {
            salt,
            base: material.base.to_vec(),
            refresh_at: material.refresh_at,
            expire_at: material.expire_at,
        })
    }
    fn tally(&self, tally: Tally) {
        self.tallies.borrow_mut().push(tally);
    }
}

fn bytes<const N: usize>(text: &str) -> [u8; N] {
    std::array::from_fn(|index| {
        u8::from_str_radix(&text[2 * index..2 * index + 2], 16).expect("hexadecimal digits")
    })
}

fn seal(key: u64) -> Seal {
    Seal {
        details: Details {
            domain: DOMAIN,
            key: KeyId(key),
            salt: Salt(77),
        },
        check: CheckValue(key as u32 + 1),
    }
}

fn flags(algorithm: Option<Algorithm>) -> Flags {
    Flags {
        cipher: 1,
        mode: u8::from(algorithm.is_some()),
        algorithm: algorithm.map_or(0, |algorithm| algorithm as u8),
    }
}

fn protections() -> [Option<Algorithm>; 3] {
    [
        None,
        Some(Algorithm::HmacSha256),
        Some(Algorithm::Aes256Cmac),
    ]
}

fn code<T>(result: Result<T, Fault>) -> Option<ErrorCode> {
    result.err().map(|fault| fault.code)
}

fn material(key: u64, base: &[u8]) -> Material<'_> {
    Material {
        domain: DOMAIN,
        key: KeyId(key),
        base,
        check: check_value(base),
        refresh_at: 10,
        expire_at: 20,
    }
}

#[test]
fn digests_match_published_and_independent_values() {
    let secret: Secret = bytes(SECRET);
    let block: [u8; 16] = bytes(BLOCK);
    assert_eq!(
        Algorithm::Aes256Cmac.token(&secret, &[]),
        bytes::<16>("028962f61b7bf89efc6b551f4667d983")
    );
    assert_eq!(
        Algorithm::Aes256Cmac.token(&secret, &[&block[..5], &block[5..]]),
        bytes::<16>("28a7023f452e8f82bd4bf28d8c37c35c")
    );
    assert_eq!(
        Algorithm::HmacSha256.token(&secret, &[b"ab", b"c"]),
        bytes::<32>("f6f38b56ca5f5b64e9769f5d7817be0478c9a8be0993705befd25ad72895cd62")
    );
    assert_eq!(
        derived(BASE, 77),
        bytes::<32>("c1e133b368085f0bc709cbadf93645df376c338145b1ee714000df7352365369")
    );
    assert_eq!(check_value(BASE), CheckValue(942195472));
}

#[test]
fn a_stream_goes_on_until_it_is_finished() {
    let vector = std::array::from_fn(|index| 0xf0 + index as u8);
    let mut stream = Stream::new(&bytes(SECRET), &vector);
    let mut text: [u8; 16] = bytes(BLOCK);
    let (first, second) = text.split_at_mut(5);
    assert_eq!(code(stream.apply(first)), None);
    assert_eq!(code(stream.finish(second)), None);
    assert_eq!(text, bytes::<16>("601ec313775789a5b7a7f504bbf3d228"));
    assert_eq!(
        code(stream.apply(&mut text)),
        Some(ErrorCode::ENCRYPT_OPS_ERROR)
    );
}

#[test]
fn a_header_admits_only_its_own_text() {
    let host = Bench::default();
    let secret = bytes(SECRET);
    let key = |number| Key {
        seal: seal(number),
        secret: &secret,
    };
    let keys = Keys {
        text: key(1),
        header: Some(key(2)),
    };
    protections().into_iter().for_each(|protection| {
        let flags = flags(protection);
        let header = Header::sealed(flags, [3; 16], &keys, b"text").expect("a header");
        let size = header_bytes(&host, 1, 1, flags).expect("a size");
        assert_eq!(header.to_bytes().len(), size);
        assert_eq!(code(header.admit(&host, &VERSIONS, &keys, b"text")), None);
        let refused = protection.map(|_| ErrorCode::ENCRYPT_HEADER_AUTHTOKEN_MISMATCH);
        assert_eq!(
            code(header.admit(&host, &VERSIONS, &keys, b"test")),
            refused
        );
        let others = Keys {
            text: key(3),
            ..keys
        };
        assert_eq!(
            code(header.admit(&host, &VERSIONS, &others, b"text")),
            Some(ErrorCode::ENCRYPT_KEY_CHECK_VALUE_MISMATCH)
        );
        let compared = |text, vector: &[u8]| {
            let check = HeaderCheck::Given;
            code(header.compare(&host, &VERSIONS, &text, &seal(2), check, vector))
        };
        assert_eq!(compared(seal(1), &[3; 16]), None);
        let mismatch = Some(ErrorCode::ENCRYPT_HEADER_METADATA_MISMATCH);
        assert_eq!(compared(seal(4), &[3; 16]), mismatch);
        assert_eq!(compared(seal(1), &[4; 16]), mismatch);
    });
}

#[test]
fn an_envelope_admits_only_its_own_text() {
    let host = Bench::default();
    let secret = bytes(SECRET);
    let key = |number| Key {
        seal: seal(number),
        secret: &secret,
    };
    let keys = Keys {
        text: key(1),
        header: Some(key(2)),
    };
    protections().into_iter().for_each(|protection| {
        let sealed = Envelope::sealed(flags(protection), [3; 16], &keys, b"text");
        let bytes = EnvelopeBytes::from(sealed.expect("an envelope"));
        assert_eq!(bytes[0], 112);
        let envelope = Envelope::from(bytes);
        assert_eq!(code(envelope.inspect(&host, &keys)), None);
        let refused = protection.map(|_| ErrorCode::ENCRYPT_HEADER_AUTHTOKEN_MISMATCH);
        let checked = protection.map(|_| envelope.authenticate(&host, &keys, b"test"));
        assert_eq!(checked.and_then(code), refused);
        let checked = protection.map(|_| envelope.authenticate(&host, &keys, b"text"));
        assert_eq!(checked.and_then(code), None);
        let mut altered = bytes;
        altered[1] = 9;
        assert_eq!(
            code(Envelope::from(altered).inspect(&host, &keys)),
            Some(ErrorCode::ENCRYPT_HEADER_METADATA_MISMATCH)
        );
    });
}

#[test]
fn a_vault_hands_out_ciphers_until_they_are_stale() {
    let host = Bench::default();
    let mut vault = Vault::default();
    let latest = vault.insert(&host, &material(1, BASE), None).expect("kept");
    let again = vault.insert(&host, &material(1, BASE), None).expect("kept");
    assert_eq!(latest, again);
    assert_eq!(
        code(vault.insert(&host, &material(1, b"other"), None)),
        Some(ErrorCode::ENCRYPT_UPDATE_CIPHER)
    );
    let salted = vault.insert(&host, &material(1, BASE), Some(Salt(50)));
    assert_eq!(salted.expect("kept").salt, Salt(50));
    assert_eq!(vault.counted(), 2);
    assert_eq!(vault.latest(&host, DOMAIN).expect("asked"), Some(latest));
    host.now.set(10.0);
    assert_eq!(vault.latest(&host, DOMAIN).expect("asked"), None);
    let known = vault.known(&host, DOMAIN, KeyId(1), Salt(50));
    assert!(known.expect("asked").is_some());
    host.now.set(20.0);
    let known = vault.known(&host, DOMAIN, KeyId(1), Salt(50));
    assert!(known.expect("asked").is_none());
    assert_eq!(
        host.tallies.take(),
        [
            Tally::LatestHit,
            Tally::LatestNeedsRefresh,
            Tally::LatestMiss,
            Tally::Hit,
            Tally::Expired,
            Tally::Miss,
        ]
    );
    assert_eq!(vault.counted(), 2);
    assert_eq!(vault.every(DOMAIN).len(), 1);
    assert_eq!(code(vault.reset(&host, DOMAIN)), None);
    assert_eq!(vault.counted(), 1);
    assert_eq!(vault.latest(&host, DOMAIN).expect("asked"), None);
    vault.clear(&host);
    assert_eq!(vault.counted(), 0);
}

#[test]
fn unusable_material_is_refused() {
    let host = Bench::default();
    let mut vault = Vault::default();
    let long = [5; 57];
    assert_eq!(
        code(vault.insert(&host, &material(1, &long), None)),
        Some(ErrorCode::ENCRYPT_MAX_BASE_CIPHER_LEN)
    );
    let unchecked = Material {
        check: CheckValue(1),
        ..material(1, BASE)
    };
    assert_eq!(
        code(vault.insert(&host, &unchecked, None)),
        Some(ErrorCode::ENCRYPT_OPS_ERROR)
    );
    assert_eq!(
        code(vault.insert(&host, &material(0, BASE), None)),
        Some(ErrorCode::ENCRYPT_INVALID_ID)
    );
    assert_eq!(
        code(vault.latest(&host, DomainId::INVALID)),
        Some(ErrorCode::ENCRYPT_INVALID_ID)
    );
    assert_eq!(vault.counted(), 0);
}
