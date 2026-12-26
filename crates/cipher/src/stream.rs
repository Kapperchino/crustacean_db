use aes::Aes256;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::fault::Fault;
use ctr::{
    Ctr128BE,
    cipher::{KeyIvInit, StreamCipher},
};

use crate::digest::Secret;

pub type Vector = [u8; 16];

pub enum Stream {
    Flowing(Box<Ctr128BE<Aes256>>),
    Spent,
}

impl Stream {
    pub fn new(secret: &Secret, vector: &Vector) -> Self {
        Self::Flowing(Box::new(Ctr128BE::new(secret.into(), vector.into())))
    }

    pub fn apply(&mut self, text: &mut [u8]) -> Result<(), Fault> {
        match self {
            Self::Flowing(cipher) => {
                cipher.apply_keystream(text);
                Ok(())
            }
            Self::Spent => Err(Fault::genuine(ErrorCode::ENCRYPT_OPS_ERROR)),
        }
    }

    pub fn finish(&mut self, text: &mut [u8]) -> Result<(), Fault> {
        self.apply(text)?;
        *self = Self::Spent;
        Ok(())
    }
}
