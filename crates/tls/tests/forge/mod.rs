#![allow(dead_code)]

use std::{
    env, fs,
    path::PathBuf,
    process,
    sync::atomic::{AtomicU64, Ordering},
};

use base64::{Engine, prelude::BASE64_STANDARD};
use pkcs8::{PrivateKeyInfo, pkcs5::pbes2::Parameters};
use ring::{
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair, KeyPair},
};

pub const PASSWORD: &str = "secret";

const SEQUENCE: u8 = 0x30;
const SET: u8 = 0x31;
const OBJECT: u8 = 0x06;
const TEXT: u8 = 0x0C;
const TIME: u8 = 0x17;
const BITS: u8 = 0x03;
const OCTETS: u8 = 0x04;
const TRUE: &[u8] = &[0x01, 0x01, 0xFF];
const SIGNATURE: &[u8] = &[0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x04, 0x03, 0x02];
const CURVE_KEY: &[u8] = &[0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x02, 0x01];
const P256: &[u8] = &[0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x03, 0x01, 0x07];

const COUNTRY: &[u8] = &[0x55, 4, 6];
const STATE: &[u8] = &[0x55, 4, 8];
const PLACE: &[u8] = &[0x55, 4, 7];
const COMPANY: &[u8] = &[0x55, 4, 10];
const UNIT: &[u8] = &[0x55, 4, 11];
const NAME: &[u8] = &[0x55, 4, 3];
const USER: &[u8] = &[0x09, 0x92, 0x26, 0x89, 0x93, 0xF2, 0x2C, 0x64, 1, 1];
const DOMAIN: &[u8] = &[0x09, 0x92, 0x26, 0x89, 0x93, 0xF2, 0x2C, 0x64, 1, 25];

const VALID: [&str; 2] = ["200101000000Z", "491231235959Z"];
const EXPIRED: [&str; 2] = ["200101000000Z", "210101000000Z"];

type Subject = &'static [(&'static [u8], &'static str)];

fn element(tag: u8, parts: &[&[u8]]) -> Vec<u8> {
    let body = parts.concat();
    let len = body.len().to_be_bytes();
    let digits: Vec<u8> = len.into_iter().skip_while(|digit| *digit == 0).collect();
    let len = match body.len() {
        0..=127 => vec![body.len() as u8],
        _ => [&[0x80 | digits.len() as u8][..], &digits].concat(),
    };
    [&[tag][..], &len, &body].concat()
}

fn name(subject: Subject) -> Vec<u8> {
    let parts: Vec<Vec<u8>> = subject
        .iter()
        .map(|(kind, text)| {
            let pair = [element(OBJECT, &[kind]), element(TEXT, &[text.as_bytes()])];
            element(SET, &[&element(SEQUENCE, &[&pair.concat()])])
        })
        .collect();
    element(SEQUENCE, &[&parts.concat()])
}

fn extension(identifier: &[u8], critical: &[u8], value: Vec<u8>) -> Vec<u8> {
    let identifier = element(OBJECT, &[identifier]);
    element(
        SEQUENCE,
        &[&identifier, critical, &element(OCTETS, &[&value])],
    )
}

#[derive(Clone, Copy)]
enum Nature {
    Authority,
    Server,
    Client,
    Plain,
}

impl Nature {
    fn extensions(self) -> Vec<u8> {
        const CONSTRAINTS: &[u8] = &[0x55, 0x1D, 0x13];
        const USAGE: &[u8] = &[0x55, 0x1D, 0x0F];
        const PURPOSES: &[u8] = &[0x55, 0x1D, 0x25];
        const NAMES: &[u8] = &[0x55, 0x1D, 0x11];
        const FOR_CLIENTS: &[u8] = &[0x2B, 6, 1, 5, 5, 7, 3, 2];
        let leaf = extension(CONSTRAINTS, TRUE, element(SEQUENCE, &[]));
        let parts = match self {
            Self::Authority => vec![
                extension(CONSTRAINTS, TRUE, element(SEQUENCE, &[TRUE])),
                extension(USAGE, TRUE, element(BITS, &[&[0x01, 0x06]])),
            ],
            Self::Server => {
                let names = [
                    element(0x82, &[b"server.example"]),
                    element(0x81, &[b"post@example"]),
                    element(0x86, &[b"fdb://server"]),
                    element(0x87, &[&[127, 0, 0, 1]]),
                ];
                vec![
                    leaf,
                    extension(NAMES, &[], element(SEQUENCE, &[&names.concat()])),
                ]
            }
            Self::Client => {
                let purposes = element(SEQUENCE, &[&element(OBJECT, &[FOR_CLIENTS])]);
                vec![leaf, extension(PURPOSES, &[], purposes)]
            }
            Self::Plain => vec![leaf],
        };
        element(0xA3, &[&element(SEQUENCE, &[&parts.concat()])])
    }
}

struct Identity {
    subject: Subject,
    key: Vec<u8>,
    certificate: Vec<u8>,
}

struct Wish {
    subject: Subject,
    nature: Nature,
    lifetime: [&'static str; 2],
}

fn pair(key: &[u8]) -> EcdsaKeyPair {
    let random = SystemRandom::new();
    EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, key, &random).unwrap()
}

impl Identity {
    fn issued(wish: Wish, issuer: Option<&Self>) -> Self {
        static ISSUED: AtomicU64 = AtomicU64::new(1);
        let random = SystemRandom::new();
        let key = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &random).unwrap();
        let key = key.as_ref().to_vec();
        let serial = ISSUED.fetch_add(1, Ordering::Relaxed).to_be_bytes();
        let algorithm = element(SEQUENCE, &[&element(OBJECT, &[SIGNATURE])]);
        let kind = [element(OBJECT, &[CURVE_KEY]), element(OBJECT, &[P256])];
        let public = [&[0][..], pair(&key).public_key().as_ref()].concat();
        let lifetime = wish.lifetime.map(|time| element(TIME, &[time.as_bytes()]));
        let content = element(
            SEQUENCE,
            &[
                &element(0xA0, &[&[0x02, 0x01, 0x02]]),
                &element(0x02, &[&[0x01], &serial]),
                &algorithm,
                &name(issuer.map_or(wish.subject, |issuer| issuer.subject)),
                &element(SEQUENCE, &[&lifetime.concat()]),
                &name(wish.subject),
                &element(
                    SEQUENCE,
                    &[
                        &element(SEQUENCE, &[&kind.concat()]),
                        &element(BITS, &[&public]),
                    ],
                ),
                &wish.nature.extensions(),
            ],
        );
        let signer = pair(issuer.map_or(&key, |issuer| &issuer.key));
        let signature = signer.sign(&random, &content).unwrap();
        let signature = element(BITS, &[&[0], signature.as_ref()]);
        Self {
            subject: wish.subject,
            certificate: element(SEQUENCE, &[&content, &algorithm, &signature]),
            key,
        }
    }

    fn shown(&self) -> String {
        armoured("CERTIFICATE", &self.certificate)
    }

    fn secret(&self) -> String {
        armoured("PRIVATE KEY", &self.key)
    }

    fn sealed(&self) -> String {
        let (salt, vector) = ([7; 16], [9; 16]);
        let scheme = Parameters::pbkdf2_sha256_aes256cbc(2_048, &salt, &vector).unwrap();
        let key = PrivateKeyInfo::try_from(&self.key[..]).unwrap();
        let sealed = key.encrypt_with_params(scheme, PASSWORD).unwrap();
        armoured("ENCRYPTED PRIVATE KEY", sealed.as_bytes())
    }
}

fn armoured(label: &str, der: &[u8]) -> String {
    let text = BASE64_STANDARD.encode(der);
    let lines: Vec<&str> = (0..text.len())
        .step_by(64)
        .map(|begin| &text[begin..text.len().min(begin + 64)])
        .collect();
    let body = lines.join("\n");
    format!("-----BEGIN {label}-----\n{body}\n-----END {label}-----\n")
}

pub struct Forge {
    folder: PathBuf,
}

impl Drop for Forge {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.folder).unwrap_or_default();
    }
}

impl Default for Forge {
    fn default() -> Self {
        static OPENED: AtomicU64 = AtomicU64::new(0);
        let number = OPENED.fetch_add(1, Ordering::Relaxed);
        let folder = format!("crustacean-forge-{}-{number}", process::id());
        let forge = Self {
            folder: env::temp_dir().join(folder),
        };
        fs::create_dir_all(&forge.folder).unwrap();
        forge.fill();
        forge
    }
}

impl Forge {
    pub fn path(&self, name: &str) -> PathBuf {
        self.folder.join(name)
    }

    fn write(&self, name: &str, text: &str) {
        fs::write(self.path(name), text).unwrap();
    }

    fn keep(&self, name: &str, identity: &Identity) {
        self.write(&format!("{name}.pem"), &identity.shown());
        self.write(&format!("{name}.key"), &identity.secret());
    }

    fn fill(&self) {
        let issued = |subject, nature, lifetime, issuer| {
            let wish = Wish {
                subject,
                nature,
                lifetime,
            };
            Identity::issued(wish, issuer)
        };
        let authority = |subject, issuer| issued(subject, Nature::Authority, VALID, issuer);
        let root = authority(&[(COMPANY, "Example Root"), (NAME, "root")], None);
        let stranger = authority(&[(COMPANY, "Example Stranger"), (NAME, "root")], None);
        let middle = authority(
            &[(COMPANY, "Example Middle"), (NAME, "middle")],
            Some(&root),
        );
        let alone = authority(&[(COMPANY, "Example"), (NAME, "alone")], None);
        let server: Subject = &[
            (COUNTRY, "NL"),
            (STATE, "Limburg"),
            (PLACE, "Town"),
            (COMPANY, "Example"),
            (UNIT, "Servers"),
            (NAME, "server"),
            (USER, "s1"),
            (DOMAIN, "example"),
        ];
        let server = issued(server, Nature::Server, VALID, Some(&middle));
        let client: Subject = &[
            (COMPANY, "Example"),
            (UNIT, "Clients"),
            (UNIT, "More"),
            (NAME, "client"),
        ];
        let client = issued(client, Nature::Client, VALID, Some(&root));
        let plain: Subject = &[(COMPANY, "Example"), (NAME, "client")];
        let foreign = issued(plain, Nature::Plain, VALID, Some(&stranger));
        let expired = issued(plain, Nature::Plain, EXPIRED, Some(&root));
        [
            ("root", &root),
            ("stranger", &stranger),
            ("middle", &middle),
            ("alone", &alone),
            ("server", &server),
            ("client", &client),
            ("foreign", &foreign),
            ("expired", &expired),
        ]
        .into_iter()
        .for_each(|(name, identity)| self.keep(name, identity));
        let chain = [server.shown(), middle.shown()].concat();
        self.write("chain.pem", &chain);
        self.write("bundle.pem", &[chain, server.secret()].concat());
        self.write("both.pem", &[middle.shown(), root.shown()].concat());
        self.write("sealed.key", &server.sealed());
    }
}
