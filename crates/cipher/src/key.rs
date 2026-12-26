use crustacean_core::error::ErrorCode;
use crustacean_encryption::key::{CheckValue, DomainId, KeyId};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Host,
};

use crate::digest::{Secret, check_value, derived};

pub const LONGEST_BASE: usize = 56;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Salt(pub u64);

impl Salt {
    pub const INVALID: Self = Self(0);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Details {
    pub domain: DomainId,
    pub key: KeyId,
    pub salt: Salt,
}

impl Details {
    pub const BYTES: usize = 24;
    pub const INVALID: Self = Self {
        domain: DomainId::INVALID,
        key: KeyId::INVALID,
        salt: Salt::INVALID,
    };

    pub fn confirm(&self, host: &impl Host, used: &Self) -> Result<(), Fault> {
        match self == used {
            true => Ok(()),
            false => {
                let event = Event::new(Severity::Warning, c"EncryptionHeaderCipherMismatch")
                    .detail(c"TextDomainId", used.domain.0)
                    .detail(c"ExpectedTextDomainId", self.domain.0)
                    .detail(c"TextBaseCipherId", used.key.0.to_string())
                    .detail(c"ExpectedTextBaseCipherId", self.key.0.to_string())
                    .detail(c"TextSalt", used.salt.0.to_string())
                    .detail(c"ExpectedTextSalt", self.salt.0.to_string());
                host.report(event);
                Err(Fault::genuine(ErrorCode::ENCRYPT_HEADER_METADATA_MISMATCH))
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Seal {
    pub details: Details,
    pub check: CheckValue,
}

impl Seal {
    pub const BYTES: usize = Details::BYTES + 4;
    pub const EMPTY: Self = Self {
        details: Details::INVALID,
        check: CheckValue(0),
    };

    pub fn to_bytes(&self) -> [u8; Self::BYTES] {
        let Details { domain, key, salt } = self.details;
        let mut bytes = [0; Self::BYTES];
        bytes[..8].copy_from_slice(&domain.0.to_le_bytes());
        bytes[8..16].copy_from_slice(&key.0.to_le_bytes());
        bytes[16..24].copy_from_slice(&salt.0.to_le_bytes());
        bytes[24..].copy_from_slice(&self.check.0.to_le_bytes());
        bytes
    }

    pub fn confirm(&self, host: &impl Host, persisted: CheckValue) -> Result<(), Fault> {
        match self.check == persisted {
            true => Ok(()),
            false => {
                let event = Event::new(Severity::Alarm, c"Sha256KCVMismatch")
                    .detail(c"Computed", self.check.0 as usize)
                    .detail(c"Persited", persisted.0 as usize)
                    .detail(c"DomainId", self.details.domain.0)
                    .detail(c"BaseCipherId", self.details.key.0.to_string());
                host.report(event);
                Err(Fault::genuine(ErrorCode::ENCRYPT_KEY_CHECK_VALUE_MISMATCH))
            }
        }
    }
}

impl From<&[u8; Seal::BYTES]> for Seal {
    fn from(bytes: &[u8; Seal::BYTES]) -> Self {
        let word = |start: usize| {
            let mut word = [0; 8];
            word.copy_from_slice(&bytes[start..start + 8]);
            u64::from_le_bytes(word)
        };
        let mut check = [0; 4];
        check.copy_from_slice(&bytes[Details::BYTES..]);
        Self {
            details: Details {
                domain: DomainId(word(0) as i64),
                key: KeyId(word(8)),
                salt: Salt(word(16)),
            },
            check: CheckValue(u32::from_le_bytes(check)),
        }
    }
}

pub fn forge(host: &impl Host, seal: &Seal, base: &[u8]) -> Result<Secret, Fault> {
    match base.len() {
        0..=LONGEST_BASE => Ok(()),
        length => {
            let event = Event::new(Severity::Alarm, c"MaxBaseCipherKeyLimit")
                .detail(c"MaxAllowed", LONGEST_BASE)
                .detail(c"BaseCipherLen", length);
            host.report(event);
            Err(Fault::genuine(ErrorCode::ENCRYPT_MAX_BASE_CIPHER_LEN))
        }
    }?;
    let computed = check_value(base);
    match computed == seal.check {
        true => Ok(derived(base, seal.details.salt.0)),
        false => {
            let kind = c"BlobCipherKeyInitBaseCipherKCVMismatch";
            let event = Event::new(Severity::Alarm, kind)
                .detail(c"DomId", seal.details.domain.0)
                .detail(c"BaseCipherId", seal.details.key.0.to_string())
                .detail(c"Computed", computed.0 as usize)
                .detail(c"BaseCipherKCV", seal.check.0 as usize);
            host.report(event);
            Err(Fault::genuine(ErrorCode::ENCRYPT_OPS_ERROR))
        }
    }
}

#[derive(Clone, Copy)]
pub struct Key<'a> {
    pub seal: Seal,
    pub secret: &'a Secret,
}

#[derive(Clone, Copy)]
pub struct Keys<'a> {
    pub text: Key<'a>,
    pub header: Option<Key<'a>>,
}

impl<'a> Keys<'a> {
    pub fn for_header(&self) -> Result<Key<'a>, Fault> {
        self.header
            .ok_or_else(|| Fault::violated("an authenticated header has a key"))
    }
}
