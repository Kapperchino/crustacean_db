use aes::Aes256;
use cmac::Cmac;
use crustacean_encryption::key::CheckValue;
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};

pub const SECRET_BYTES: usize = 32;
pub const TOKEN_BYTES: usize = 32;

pub type Secret = [u8; SECRET_BYTES];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Algorithm {
    HmacSha256 = 1,
    Aes256Cmac = 2,
}

impl Algorithm {
    pub const EVERY: [Self; 2] = [Self::HmacSha256, Self::Aes256Cmac];

    pub fn from_code(code: u8) -> Option<Self> {
        Self::EVERY
            .into_iter()
            .find(|algorithm| *algorithm as u8 == code)
    }

    pub fn token_bytes(self) -> usize {
        match self {
            Self::HmacSha256 => 32,
            Self::Aes256Cmac => 16,
        }
    }

    pub fn token(self, secret: &Secret, parts: &[&[u8]]) -> Vec<u8> {
        match self {
            Self::HmacSha256 => signed(Hmac::<Sha256>::new_from_slice(secret).ok(), parts),
            Self::Aes256Cmac => signed(Cmac::<Aes256>::new_from_slice(secret).ok(), parts),
        }
    }
}

fn signed(code: Option<impl Mac>, parts: &[&[u8]]) -> Vec<u8> {
    let mut code = code.expect("a derived secret fits every algorithm");
    parts.iter().for_each(|part| code.update(part));
    code.finalize().into_bytes().to_vec()
}

pub fn check_value(base: &[u8]) -> CheckValue {
    let digest = Sha256::digest(base);
    CheckValue(u32::from_le_bytes([
        digest[0], digest[1], digest[2], digest[3],
    ]))
}

pub fn derived(base: &[u8], salt: u64) -> Secret {
    let code = Hmac::<Sha256>::new_from_slice(base).ok();
    signed(code, &[base, &salt.to_le_bytes()])
        .try_into()
        .expect("a hash fills a secret")
}
