use aes::{
    Aes256,
    cipher::{BlockCipherEncrypt, KeyInit},
};
use ctr::{
    Ctr32BE,
    cipher::{KeyIvInit, StreamCipher, StreamCipherSeek},
};
use ghash::{GHash, universal_hash::UniversalHash};
use xxhash_rust::xxh3::xxh3_128;

use crate::digest::Secret;

const BLOCK_BYTES: usize = 4096;
const UNIT_BYTES: usize = 16;
const VECTOR_BITS: u128 = 128;

type Unit = [u8; UNIT_BYTES];

#[derive(Clone)]
pub struct FileCipher {
    secret: Secret,
    salt: [u8; 12],
    hash: GHash,
}

impl FileCipher {
    pub fn new(secret: Secret, path: &str) -> Self {
        let name = path.rsplit('/').next().unwrap_or(path);
        let stem = name.split('.').next().unwrap_or(name);
        let digest = xxh3_128(stem.as_bytes());
        let (high, low) = ((digest >> 64) as u64, digest as u64);
        let mut salt = [0; 12];
        salt[..8].copy_from_slice(&high.to_le_bytes());
        salt[8..].copy_from_slice(&low.to_le_bytes()[..4]);
        let mut subkey = Unit::default().into();
        Aes256::new(&secret.into()).encrypt_block(&mut subkey);
        Self {
            hash: GHash::new(&subkey),
            secret,
            salt,
        }
    }

    pub fn apply(&self, offset: u64, text: &mut [u8]) {
        let within = offset as usize % BLOCK_BYTES;
        let (first, rest) = text.split_at_mut(text.len().min(BLOCK_BYTES - within));
        let block = (offset / BLOCK_BYTES as u64) as u32;
        let mut stream = self.stream(block);
        stream.seek(within);
        stream.apply_keystream(first);
        (block + 1..)
            .zip(rest.chunks_mut(BLOCK_BYTES))
            .for_each(|(block, text)| self.stream(block).apply_keystream(text));
    }

    fn stream(&self, block: u32) -> Ctr32BE<Aes256> {
        let mut vector = Unit::default();
        vector[..12].copy_from_slice(&self.salt);
        vector[12..].copy_from_slice(&block.to_le_bytes());
        let mut hash = self.hash.clone();
        hash.update(&[vector.into(), VECTOR_BITS.to_be_bytes().into()]);
        let start: Unit = hash.finalize().into();
        let counter = u32::from_be_bytes([start[12], start[13], start[14], start[15]]);
        let mut next = start;
        next[12..].copy_from_slice(&counter.wrapping_add(1).to_be_bytes());
        Ctr32BE::new(&self.secret.into(), &next.into())
    }
}

#[cfg(test)]
mod tests {
    use aes_gcm::{
        AesGcm,
        aead::{AeadInOut, consts::U16},
    };

    use super::*;

    const SECRET: Secret = [7; 32];
    const PATH: &str = "/backups/logs/0000/log,1,2,ab,1048576.0011.temp";

    fn sealed(cipher: &FileCipher, plain: &[u8]) -> Vec<u8> {
        plain
            .chunks(BLOCK_BYTES)
            .enumerate()
            .flat_map(|(block, plain)| {
                let mut vector = Unit::default();
                vector[..12].copy_from_slice(&cipher.salt);
                vector[12..].copy_from_slice(&(block as u32).to_le_bytes());
                let mut text = plain.to_vec();
                AesGcm::<Aes256, U16>::new(&SECRET.into())
                    .encrypt_inout_detached(&vector.into(), b"", text.as_mut_slice().into())
                    .unwrap();
                text
            })
            .collect()
    }

    #[test]
    fn every_block_is_sealed_like_a_message_of_its_own() {
        let cipher = FileCipher::new(SECRET, PATH);
        let plain: Vec<u8> = (0..10_000_u32).map(|place| place as u8).collect();
        let expected = sealed(&cipher, &plain);
        let mut text = plain.clone();
        cipher.apply(0, &mut text);
        assert_eq!(text, expected);
        cipher.apply(0, &mut text);
        assert_eq!(text, plain);
    }

    #[test]
    fn any_part_can_be_opened_alone() {
        let cipher = FileCipher::new(SECRET, PATH);
        let plain: Vec<u8> = (0..10_000_u32).map(|place| (place / 7) as u8).collect();
        let mut text = plain.clone();
        cipher.apply(0, &mut text);
        [(0, 1), (4095, 2), (4096, 4096), (5000, 5000), (9999, 1)]
            .into_iter()
            .for_each(|(begin, bytes)| {
                let mut part = text[begin..begin + bytes].to_vec();
                cipher.apply(begin as u64, &mut part);
                assert_eq!(part, plain[begin..begin + bytes]);
            });
    }

    #[test]
    fn a_draft_and_its_file_share_their_salt() {
        let finished = FileCipher::new(SECRET, "logs/0000/log,1,2,ab,1048576");
        assert_eq!(FileCipher::new(SECRET, PATH).salt, finished.salt);
        let other = FileCipher::new(SECRET, "logs/0000/log,1,3,ab,1048576");
        assert_ne!(other.salt, finished.salt);
    }
}
