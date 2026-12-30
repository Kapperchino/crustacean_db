use crustacean_blob::boundary::{Change, Mutation};
use crustacean_cipher::key::{Details, Salt, Seal};
use crustacean_core::{interval::Interval, key::KeyRange, version::Version};
use crustacean_encryption::key::{CheckValue, DomainId, KeyId};
use crustacean_granules::{
    cipher::{CipherKey, CipherKeys},
    reading::{Chunk, Sealed},
    records::StoredFile,
};
use crustacean_runtime::fault::Fault;
use crustacean_wire::interface::{
    granules::{BlobFilePointer, BlobGranuleChunk, GranuleCipherKey, GranuleCipherKeys},
    proxy::MutationRecord,
};

use crate::{blob_worker::GranuleCipher, voice::Voice};

const SET: u8 = 0;

struct Recent {
    version: Version,
    mutation: MutationRecord,
}

pub struct NativeChunk {
    voice: Voice,
    chunk: BlobGranuleChunk,
    recent: Vec<Recent>,
}

impl NativeChunk {
    pub fn new(voice: &Voice, chunk: BlobGranuleChunk) -> Self {
        let groups = chunk.new_deltas.mutations.iter();
        let recent = groups.flat_map(|group| {
            group.mutations.iter().map(|mutation| Recent {
                version: group.version,
                mutation: mutation.expanded(),
            })
        });
        Self {
            recent: recent.collect(),
            voice: voice.clone(),
            chunk,
        }
    }

    fn sealed(&self, pointer: &BlobFilePointer) -> Sealed<GranuleCipher> {
        let cipher = pointer.cipher_keys.as_ref();
        Sealed {
            file: StoredFile {
                name: pointer.name.clone(),
                offset: pointer.offset,
                length: pointer.length,
                whole_length: pointer.full_length,
                ..StoredFile::extension(pointer.version)
            },
            cipher: cipher.map(|keys| GranuleCipher::of(&cipher_keys(keys), &self.voice)),
        }
    }
}

fn cipher_key(key: &GranuleCipherKey) -> CipherKey {
    CipherKey {
        seal: Seal {
            details: Details {
                domain: DomainId(key.domain),
                key: KeyId(key.id),
                salt: Salt(key.salt),
            },
            check: CheckValue(key.check_value),
        },
        base: key.key.clone(),
    }
}

fn cipher_keys(keys: &GranuleCipherKeys) -> CipherKeys {
    CipherKeys {
        text: cipher_key(&keys.text),
        header: cipher_key(&keys.header),
        vector: keys.initialization_vector.clone(),
    }
}

impl Recent {
    fn as_mutation(&self) -> Result<Mutation<'_>, Fault> {
        let MutationRecord {
            kind,
            first,
            second,
        } = &self.mutation;
        let change = match *kind {
            SET => Ok(Change::Set {
                key: first,
                value: second,
            }),
            _ => Interval::new(first, second)
                .map(Change::clear)
                .map_err(Fault::genuine),
        };
        Ok(Mutation {
            version: self.version,
            change: change?,
        })
    }
}

impl Chunk for NativeChunk {
    type Cipher = GranuleCipher;

    fn range(&self) -> KeyRange {
        self.chunk.range.clone()
    }

    fn included(&self) -> Version {
        self.chunk.included_version
    }

    fn snapshot(&self) -> Option<Sealed<GranuleCipher>> {
        let snapshot = self.chunk.snapshot_file.as_ref();
        snapshot.map(|pointer| self.sealed(pointer))
    }

    fn deltas(&self) -> Vec<Sealed<GranuleCipher>> {
        let deltas = self.chunk.delta_files.iter();
        deltas.map(|pointer| self.sealed(pointer)).collect()
    }

    fn recent(&self) -> Result<Vec<Mutation<'_>>, Fault> {
        self.recent.iter().map(Recent::as_mutation).collect()
    }
}
