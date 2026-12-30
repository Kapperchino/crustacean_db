use bytes::Bytes;
use crustacean_cipher::digest::{Algorithm, Secret, check_value};
use crustacean_encryption::{
    inquiry::KmsRequest,
    key::{DomainId, KeyId},
    metadata::Metadata,
    simulated::{Pace, Vault, VaultKey},
};
use crustacean_runtime::host::{Host, Operation};

use crate::{key_proxy::errands::Errands, voice::Voice};

const SEED: Secret = *b"0c39e7906db6d51ac0573d328ce1b6be";
const PADDING: u8 = b'b';
const KEY_BYTES: usize = 32;
const LONGEST_KEY: u64 = 56;
const METADATA_SECONDS: f64 = 3600.0;

pub struct TrialVault {
    pub voice: Voice,
    pub errands: Errands,
    pub most_keys: u64,
    pub place: String,
}

fn secret(number: u64) -> Bytes {
    let surplus = match number % 2 {
        0 => number % (LONGEST_KEY - KEY_BYTES as u64),
        _ => 0,
    };
    let number = (number as i32).to_le_bytes();
    let mut secret = Algorithm::HmacSha256.token(&SEED, &[&number]);
    secret.resize(KEY_BYTES + surplus as usize, PADDING);
    secret.into()
}

impl Vault for TrialVault {
    fn next_request(&self) -> Operation<KmsRequest> {
        self.errands.next()
    }

    fn key(&self, KeyId(number): KeyId) -> Option<VaultKey> {
        (1..=self.most_keys).contains(&number).then(|| {
            let secret = secret(number);
            VaultKey {
                id: KeyId(number),
                check: check_value(&secret),
                secret,
            }
        })
    }

    fn key_of(&self, DomainId(domain): DomainId) -> Option<VaultKey> {
        self.key(KeyId(1 + domain.unsigned_abs() % self.most_keys))
    }

    fn invent_metadata(&self, domain: DomainId) -> Metadata {
        let refresh_at = self.voice.now() + self.voice.uniform() * METADATA_SECONDS;
        Metadata {
            domain,
            base: Some(format!("{}{}/", self.place, domain.0).into()),
            partitions: Vec::new(),
            refresh_at,
            expire_at: refresh_at + self.voice.uniform() * METADATA_SECONDS,
        }
    }

    fn pace(&self) -> Pace {
        Pace::Normal
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_have_the_lengths_and_the_padding_of_upstream() {
        assert_eq!(secret(1).len(), 32);
        assert_eq!(secret(2).len(), 34);
        assert_eq!(secret(24).len(), 32);
        assert_eq!(secret(46).len(), 54);
        assert_eq!(secret(2)[32..], *b"bb");
        assert_ne!(secret(1), secret(3));
    }
}
