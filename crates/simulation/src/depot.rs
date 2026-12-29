use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_backup::services::LogFile;
use crustacean_blob::container::{Cipher, Sealed};
use crustacean_cipher::key::Details;
use crustacean_core::error::ErrorCode;
use crustacean_granules::{
    cipher::{CipherKey, CipherKeys},
    depot::{Draft, Layout, Opener, Store},
};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    backup_worker::FlowLogFile,
    cipher::RawSeal,
    flow::{Outcome, RawOperation, finished, started},
    granule::FlowCipher,
    host::FlowFile,
    memory::Items,
};

type RawStore = c_void;
type RawKeys = c_void;
type RawKey = c_void;

#[repr(C)]
pub struct RawBlobSeal {
    seal: RawSeal,
    base: Items<u8>,
}

#[repr(C)]
struct RawBlobSeals {
    text: RawBlobSeal,
    header: RawBlobSeal,
    vector: Items<u8>,
}

impl From<&CipherKey> for RawBlobSeal {
    fn from(key: &CipherKey) -> Self {
        Self {
            seal: key.seal.into(),
            base: key.base.as_ref().into(),
        }
    }
}

impl From<&CipherKeys> for RawBlobSeals {
    fn from(keys: &CipherKeys) -> Self {
        Self {
            text: RawBlobSeal::from(&keys.text),
            header: RawBlobSeal::from(&keys.header),
            vector: keys.vector.as_ref().into(),
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_depot_open(url: Items<u8>, backup_layout: i32) -> Outcome;
    fn crustacean_depot_clone(store: *const RawStore) -> *mut RawStore;
    fn crustacean_depot_drop(store: *mut RawStore);
    fn crustacean_depot_write_whole(
        store: *const RawStore,
        name: Items<u8>,
        contents: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_depot_create(store: *const RawStore, name: Items<u8>) -> *mut RawOperation;
    fn crustacean_depot_read(store: *const RawStore, name: Items<u8>) -> *mut RawOperation;
    fn crustacean_depot_delete(store: *const RawStore, name: Items<u8>) -> Outcome;
    fn crustacean_blob_keys_new(seals: *const RawBlobSeals) -> *mut RawKeys;
    fn crustacean_blob_keys_context(keys: *const RawKeys) -> *const c_void;
    fn crustacean_blob_keys_drop(keys: *mut RawKeys);
    fn crustacean_blob_key_view(key: *const RawKey) -> RawBlobSeal;
    fn crustacean_blob_key_drop(key: *mut RawKey);
    fn crustacean_random_bytes(target: *mut u8, length: i32);
}

pub struct FlowStore(*mut RawStore);

impl Clone for FlowStore {
    fn clone(&self) -> Self {
        Self(unsafe { crustacean_depot_clone(self.0) })
    }
}

impl Drop for FlowStore {
    fn drop(&mut self) {
        unsafe { crustacean_depot_drop(self.0) };
    }
}

impl FlowStore {
    pub fn raw(&self) -> *const c_void {
        self.0
    }

    pub fn opening(&self, name: &str) -> Operation<u64> {
        started(unsafe { crustacean_depot_read(self.0, name.as_bytes().into()) })
    }
}

impl Draft for FlowLogFile {
    fn append(&self, contents: Bytes) -> Operation<()> {
        LogFile::append(self, contents)
    }

    fn finish(&self) -> Operation<()> {
        LogFile::finish(self)
    }
}

async fn read_part(opening: Operation<u64>, offset: i64, length: i64) -> Result<Bytes, Fault> {
    let file = FlowFile::received(opening.await?)?;
    let read = file.read_up_to(length as usize, offset).await?;
    match read.len() as i64 == length {
        true => Ok(read),
        false => Err(Fault::violated("a stored file is read whole")),
    }
}

impl Store for FlowStore {
    type Draft = FlowLogFile;

    fn write_whole(&self, name: &str, contents: &Bytes) -> Operation<()> {
        finished(unsafe {
            crustacean_depot_write_whole(self.0, name.as_bytes().into(), contents.as_ref().into())
        })
    }

    fn create(&self, name: &str) -> Operation<FlowLogFile> {
        started(unsafe { crustacean_depot_create(self.0, name.as_bytes().into()) })
            .map_ok(FlowLogFile::received)
            .boxed_local()
    }

    fn read(&self, name: &str, offset: i64, length: i64) -> Operation<Bytes> {
        read_part(self.opening(name), offset, length).boxed_local()
    }

    fn delete(&self, name: &str) -> Result<Operation<()>, Fault> {
        unsafe { crustacean_depot_delete(self.0, name.as_bytes().into()) }
            .result()
            .map(|deletion| finished(deletion as *mut RawOperation))
    }
}

#[derive(Clone, Copy)]
pub struct FlowOpener;

impl Opener for FlowOpener {
    type Store = FlowStore;

    fn open(&self, url: &[u8], layout: Layout) -> Result<FlowStore, Fault> {
        let backup_layout = i32::from(layout == Layout::Backup);
        unsafe { crustacean_depot_open(url.into(), backup_layout) }
            .result()
            .map(|store| FlowStore(store as *mut RawStore))
    }
}

struct OwnedKeys(*mut RawKeys);

impl Drop for OwnedKeys {
    fn drop(&mut self) {
        unsafe { crustacean_blob_keys_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowKeys(Rc<OwnedKeys>);

impl From<&CipherKeys> for FlowKeys {
    fn from(keys: &CipherKeys) -> Self {
        let raw = unsafe { crustacean_blob_keys_new(&RawBlobSeals::from(keys)) };
        Self(Rc::new(OwnedKeys(raw)))
    }
}

impl FlowKeys {
    pub fn cipher(&self) -> FlowCipher {
        FlowCipher::of(unsafe { crustacean_blob_keys_context(self.0.0) })
    }
}

impl Cipher for FlowKeys {
    fn seal(&self, plain: &[u8]) -> Result<Sealed, ErrorCode> {
        self.cipher().seal(plain)
    }

    fn open(&self, header: &[u8], contents: &[u8]) -> Result<Vec<u8>, ErrorCode> {
        self.cipher().open(header, contents)
    }
}

pub fn forged(operation: *mut RawOperation) -> Operation<CipherKey> {
    started(operation)
        .map_ok(|key| {
            let key = key as *mut RawKey;
            let seal = unsafe { crustacean_blob_key_view(key) };
            let forged = CipherKey {
                seal: seal.seal.into(),
                base: unsafe { seal.base.to_bytes() },
            };
            unsafe { crustacean_blob_key_drop(key) };
            forged
        })
        .boxed_local()
}

pub fn sought(details: Details) -> RawSeal {
    RawSeal::wanted(details)
}

pub fn random_bytes(length: usize) -> Bytes {
    let mut bytes = vec![0; length];
    unsafe { crustacean_random_bytes(bytes.as_mut_ptr(), length as i32) };
    bytes.into()
}
