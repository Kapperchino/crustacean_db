use bytes::Bytes;
use crustacean_blob::container::{Cipher, Sealed};
use crustacean_cipher::{
    digest::Secret,
    header::{COUNTER_MODE, Flags, Header, HeaderCheck, Mode, Versions},
    key::{Details, Key, Keys, Seal, forge},
    stream::{Stream, Vector},
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{fault::Fault, host::Host};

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

pub struct Unlocked<H> {
    host: H,
    text: (Seal, Secret),
    header: (Seal, Secret),
    vector: Vector,
}

impl CipherKeys {
    pub fn unlocked<H: Host>(&self, host: &H) -> Result<Unlocked<H>, Fault> {
        let secret = |key: &CipherKey| {
            let secret = forge(host, &key.seal, &key.base)?;
            Ok::<_, Fault>((key.seal, secret))
        };
        let vector = self.vector.first_chunk::<VECTOR_BYTES>();
        let missing = || Fault::violated("a granule cipher has a whole vector");
        Ok(Unlocked {
            host: host.clone(),
            text: secret(&self.text)?,
            header: secret(&self.header)?,
            vector: *vector.ok_or_else(missing)?,
        })
    }
}

impl<H: Host> Unlocked<H> {
    fn keys(&self) -> Keys<'_> {
        Keys {
            text: Key {
                seal: self.text.0,
                secret: &self.text.1,
            },
            header: Some(Key {
                seal: self.header.0,
                secret: &self.header.1,
            }),
        }
    }

    fn sealed(&self, plain: &[u8]) -> Result<Sealed, Fault> {
        let mut contents = plain.to_vec();
        Stream::new(&self.text.1, &self.vector).finish(&mut contents)?;
        let flags = Flags {
            cipher: COUNTER_MODE,
            mode: Mode::Single as u8,
            algorithm: crustacean_cipher::digest::Algorithm::HmacSha256 as u8,
        };
        let header = Header::sealed(flags, self.vector, &self.keys(), &contents)?;
        Ok(Sealed {
            header: header.to_bytes(),
            contents,
        })
    }

    fn opened(&self, header: &[u8], contents: &[u8]) -> Result<Vec<u8>, Fault> {
        let (host, versions) = (&self.host, Versions::NEWEST);
        let header = Header::read(header)?;
        header.compare(
            host,
            &versions,
            &self.text.0,
            &self.header.0,
            HeaderCheck::Given,
            &self.vector,
        )?;
        header.admit(host, &versions, &self.keys(), contents)?;
        let mut plain = contents.to_vec();
        Stream::new(&self.text.1, &self.vector).finish(&mut plain)?;
        Ok(plain)
    }
}

impl<H: Host> Cipher for Unlocked<H> {
    fn seal(&self, plain: &[u8]) -> Result<Sealed, ErrorCode> {
        self.sealed(plain).map_err(|fault| fault.code)
    }

    fn open(&self, header: &[u8], contents: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        self.opened(header, contents).map_err(|fault| fault.code)
    }
}
