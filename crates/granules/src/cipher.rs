use bytes::Bytes;
use crustacean_cipher::key::{Details, Seal};

use crate::records::CipherNote;

pub const VECTOR_BYTES: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CipherKey {
    pub seal: Seal,
    pub base: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CipherKeys {
    pub text: CipherKey,
    pub header: CipherKey,
    pub vector: Bytes,
}

impl From<&CipherKeys> for CipherNote {
    fn from(keys: &CipherKeys) -> Self {
        Self {
            text: keys.text.seal,
            header: keys.header.seal,
            vector: keys.vector.clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Wanted {
    pub text: Details,
    pub header: Details,
}

impl From<&CipherNote> for Wanted {
    fn from(note: &CipherNote) -> Self {
        Self {
            text: note.text.details,
            header: note.header.details,
        }
    }
}
