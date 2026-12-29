use std::{
    cell::Cell,
    ffi::{CStr, c_void},
    mem::ManuallyDrop,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::{
    container::{
        entry::Listed,
        place::{Place, RelativePaths, Shelfmark, Threshold, list_places, locate, read_address},
        vault::{Purpose, Vault, demolish_folder, list_vaults},
    },
    tool::office::Requests,
    wire::Writer,
};
use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage::host::File;
use crustacean_web::{
    blob::{
        address::{Credentials, Located, Reading, Signature},
        bucket::{Bucket, Presence},
        credentials::Files,
        endpoint::{Endpoint, Store, StoreKnobs, Tally},
        knobs::{BlobKnobs, Knob},
        pool::Pools,
        signing::Signing,
        upload::Upload,
    },
    connection::{Network, Pace, WireKnobs},
    destination::{Destination, Security},
    faults::INVALID_ADDRESS,
    message::{Headers, Verb},
    utc::Utc,
};
use futures::FutureExt;

use crate::{
    container::{FlowShelf, RawShelf},
    file_backup::lossy,
    flow::{Outcome, RawCompletion, RawOperation, fetched, finished, started},
    host::{FlowFile, FlowHost, FlowNote, RawFile},
    memory::{Collector, Copied, Items, collected},
    web::{FlowAddress, FlowNetwork, FlowWire},
};

type RawFilter = c_void;

#[repr(C)]
struct RawStoreKnobs {
    defaults: BlobKnobs,
    signature: Signature,
    relative_paths: RelativePaths,
    encryption: Items<u8>,
    deletions: usize,
}

unsafe extern "C-unwind" {
    fn crustacean_store_knobs() -> RawStoreKnobs;
    fn crustacean_store_begin_statistics();
    fn crustacean_store_count(tally: Tally);
    fn crustacean_store_measure(seconds: f64);
    fn crustacean_store_credentials(paths: Collector<Items<u8>>) -> i32;
    fn crustacean_store_open_file(path: Items<u8>) -> *mut RawOperation;
    fn crustacean_store_read_file(file: *mut RawFile, bytes: i64) -> *mut RawOperation;
    fn crustacean_filter_admits(filter: *const RawFilter, path: Items<u8>) -> i32;
    fn crustacean_filter_drop(filter: *mut RawFilter);
    fn crustacean_shelf_retain(shelf: *mut RawShelf);
    fn crustacean_shelf_release(shelf: *mut RawShelf);
    fn crustacean_vault_settle(shelf: *mut RawShelf) -> *mut RawOperation;
    fn crustacean_place_absolute(path: Items<u8>) -> Outcome;
    fn crustacean_place_erase(path: Items<u8>) -> i32;
    fn crustacean_place_folders(path: Items<u8>, folders: Collector<Items<u8>>);
    fn crustacean_place_proxy() -> *mut c_void;
    fn crustacean_place_refusal() -> *mut c_void;
    fn crustacean_place_refuse(explanation: Items<u8>);
    fn crustacean_place_folder(path: Items<u8>, key_file: *const c_void) -> *mut RawShelf;
    fn crustacean_place_vault(vault: *mut c_void, key_file: *const c_void) -> *mut RawShelf;
}

struct Traffic {
    successful: Cell<i64>,
    failed: Cell<i64>,
    sent: Rc<Cell<i64>>,
}

thread_local! {
    static POOLS: ManuallyDrop<Rc<Pools<FlowWire>>> = ManuallyDrop::new(Rc::default());
    static TRAFFIC: Traffic = Traffic {
        successful: Cell::new(0),
        failed: Cell::new(0),
        sent: Rc::default(),
    };
}

fn increase(count: &Cell<i64>) {
    count.set(count.get() + 1);
}

pub fn traffic() -> Requests {
    TRAFFIC.with(|traffic| Requests {
        failed: traffic.failed.get(),
        successful: traffic.successful.get(),
        bytes_sent: traffic.sent.get(),
    })
}

fn told(text: &Items<u8>) -> String {
    String::from_utf8_lossy(unsafe { text.as_slice() }).into_owned()
}

fn text(Copied(text): Copied) -> String {
    String::from_utf8_lossy(&text).into_owned()
}

#[derive(Clone)]
pub struct FlowStore {
    network: FlowNetwork,
    knobs: Rc<StoreKnobs>,
}

impl FlowStore {
    fn open() -> Self {
        let raw = unsafe { crustacean_store_knobs() };
        Self {
            network: FlowNetwork::open(),
            knobs: Rc::new(StoreKnobs {
                defaults: raw.defaults,
                signature: raw.signature,
                encryption: told(&raw.encryption),
                deletions: raw.deletions,
            }),
        }
    }

    fn bucket(shelfmark: Shelfmark) -> Bucket<Self> {
        unsafe { crustacean_store_begin_statistics() };
        Bucket {
            endpoint: Rc::new(Endpoint::open(Self::open(), shelfmark.address)),
            name: shelfmark.bucket,
        }
    }
}

impl Network for FlowStore {
    type Host = FlowHost;
    type Connection = FlowWire;
    type Address = FlowAddress;
    type Note = FlowNote;

    fn host(&self) -> &FlowHost {
        self.network.host()
    }

    fn knobs(&self) -> &WireKnobs {
        self.network.knobs()
    }

    fn pace(&self) -> Pace {
        self.network.pace()
    }

    fn unique_id(&self) -> String {
        self.network.unique_id()
    }

    fn begin_note(&self, kind: &'static CStr) -> FlowNote {
        self.network.begin_note(kind)
    }

    fn connect(&self, to: &Destination, security: Security) -> Operation<FlowWire> {
        self.network.connect(to, security)
    }

    fn resolve(&self, destination: &Destination) -> Operation<Vec<FlowAddress>> {
        self.network.resolve(destination)
    }

    fn secure(&self, tunnel: FlowWire, address: FlowAddress) -> Operation<FlowWire> {
        self.network.secure(tunnel, address)
    }
}

#[derive(Clone)]
pub struct FlowCredentials(Vec<String>);

const HOST: FlowHost = FlowHost { id: [0; 2] };

impl Files for FlowCredentials {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &HOST
    }

    fn paths(&self) -> Vec<String> {
        self.0.clone()
    }

    fn read(&self, path: &str) -> Operation<Bytes> {
        let opened = started(unsafe { crustacean_store_open_file(path.as_bytes().into()) });
        async move {
            let file = FlowFile::received(opened.await?)?;
            let bytes = file.size().await?;
            let contents = fetched(unsafe { crustacean_store_read_file(file.as_ptr(), bytes) });
            contents.await.map(Bytes::from)
        }
        .boxed_local()
    }
}

impl Store for FlowStore {
    type Files = FlowCredentials;

    fn store_knobs(&self) -> &StoreKnobs {
        &self.knobs
    }

    fn credential_files(&self) -> Option<FlowCredentials> {
        let mut are_known = 0;
        let paths = collected::<Items<u8>, Copied>(|paths| {
            are_known = unsafe { crustacean_store_credentials(paths) };
        });
        let paths = paths.into_iter().map(text).collect();
        (are_known != 0).then_some(FlowCredentials(paths))
    }

    fn pools(&self) -> Rc<Pools<FlowWire>> {
        POOLS.with(|pools| Rc::clone(pools))
    }

    fn sent(&self) -> Rc<Cell<i64>> {
        TRAFFIC.with(|traffic| traffic.sent.clone())
    }

    fn count(&self, tally: Tally) {
        TRAFFIC.with(|traffic| match tally {
            Tally::Successful => increase(&traffic.successful),
            Tally::Failed => increase(&traffic.failed),
            Tally::New | Tally::Expired | Tally::Reused | Tally::FastRetry => {}
        });
        unsafe { crustacean_store_count(tally) };
    }

    fn measure(&self, seconds: f64) {
        unsafe { crustacean_store_measure(seconds) };
    }
}

struct FlowThreshold {
    knobs: RawStoreKnobs,
}

impl FlowThreshold {
    fn open() -> Self {
        Self {
            knobs: unsafe { crustacean_store_knobs() },
        }
    }
}

impl Threshold for FlowThreshold {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &HOST
    }

    fn relative_paths(&self) -> RelativePaths {
        self.knobs.relative_paths
    }

    fn absolute(&self, path: &str) -> Result<String, Fault> {
        unsafe { crustacean_place_absolute(path.as_bytes().into()) }
            .result()
            .map(|text| lossy(text as *mut c_void))
    }

    fn folders(&self, path: &str) -> Vec<String> {
        let path = path.as_bytes().into();
        collected::<Items<u8>, Copied>(|folders| unsafe {
            crustacean_place_folders(path, folders);
        })
        .into_iter()
        .map(text)
        .collect()
    }

    fn agent_proxy(&self) -> Option<String> {
        let proxy = unsafe { crustacean_place_proxy() };
        (!proxy.is_null()).then(|| lossy(proxy))
    }

    fn reading<'a>(&self, proxy: Option<&'a str>) -> Reading<'a> {
        Reading {
            proxy,
            defaults: self.knobs.defaults,
            signature: self.knobs.signature,
        }
    }

    fn refusal(&self) -> String {
        lossy(unsafe { crustacean_place_refusal() })
    }

    fn refuse(&self, explanation: &str) {
        unsafe { crustacean_place_refuse(explanation.as_bytes().into()) };
    }
}

pub struct FlowVault(Vault<FlowStore>);

unsafe fn given_proxy(proxy: &Items<u8>) -> Option<String> {
    let proxy = unsafe { proxy.as_label() };
    proxy.map(|proxy| String::from_utf8_lossy(proxy).into_owned())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_place_open(
    url: Items<u8>,
    proxy: Items<u8>,
    purpose: Purpose,
    key_file: *const c_void,
) -> Outcome {
    let (url, proxy) = (told(&url), unsafe { given_proxy(&proxy) });
    let place = locate(&FlowThreshold::open(), &url, proxy.as_deref());
    let shelf = place.map(|place| match place {
        Place::Folder(path) => unsafe { crustacean_place_folder(path.as_bytes().into(), key_file) },
        Place::Store(shelfmark) => {
            let name = shelfmark.name.clone();
            let vault = Vault::new(FlowStore::bucket(*shelfmark), name, purpose);
            let vault = Box::into_raw(Box::new(FlowVault(vault)));
            unsafe { crustacean_place_vault(vault.cast(), key_file) }
        }
    });
    shelf.map(|shelf| shelf as u64).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_place_list(
    url: Items<u8>,
    proxy: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let (url, proxy) = (told(&url), unsafe { given_proxy(&proxy) });
    completion.run(async move {
        let threshold = FlowThreshold::open();
        let list_store =
            async |shelfmark: Shelfmark| list_vaults(&FlowStore::bucket(shelfmark)).await;
        let places = list_places(&threshold, &url, proxy.as_deref(), list_store).await?;
        let writer = Writer::default().i32(places.len() as i32);
        let written = places
            .iter()
            .fold(writer, |writer, place| writer.text(place.as_bytes()));
        Ok(written.finish())
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_drop(vault: *mut FlowVault) {
    drop(unsafe { Box::from_raw(vault) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_place_demolish(
    shelf: *mut c_void,
    path: Items<u8>,
    deleted: *mut i32,
    completion: RawCompletion,
) -> u64 {
    let shelf = unsafe { FlowShelf::received(shelf.cast()) };
    let path = unsafe { path.to_bytes() };
    completion.run(async move {
        let erase = || {
            let count = unsafe { crustacean_place_erase(path.as_ref().into()) };
            if let Some(deleted) = unsafe { deleted.as_mut() } {
                *deleted = count;
            }
        };
        demolish_folder(&shelf, erase).await
    })
}

struct Held(*mut RawShelf);

impl Held {
    unsafe fn retained(shelf: *mut RawShelf) -> Self {
        unsafe { crustacean_shelf_retain(shelf) };
        Self(shelf)
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        unsafe { crustacean_shelf_release(self.0) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_create(
    vault: &FlowVault,
    shelf: *mut c_void,
    completion: RawCompletion,
) -> u64 {
    let held = unsafe { Held::retained(shelf.cast()) };
    let settle = move || finished(unsafe { crustacean_vault_settle(held.0) });
    completion.run(vault.0.clone().create(settle))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_exists(
    vault: &FlowVault,
    completion: RawCompletion,
) -> u64 {
    let presence = vault.0.clone().presence();
    completion.run(async move { Ok(i64::from(presence.await? == Presence::Present)) })
}

struct FlowFilter(*mut RawFilter);

impl FlowFilter {
    fn admits(&self, path: &str) -> bool {
        self.0.is_null() || unsafe { crustacean_filter_admits(self.0, path.as_bytes().into()) } != 0
    }
}

impl Drop for FlowFilter {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { crustacean_filter_drop(self.0) };
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_list(
    vault: &FlowVault,
    folder: Items<u8>,
    filter: *mut c_void,
    completion: RawCompletion,
) -> u64 {
    let filter = FlowFilter(filter);
    let filter = Rc::new(move |path: &str| filter.admits(path));
    let listing = vault.0.clone().list(told(&folder), filter);
    completion.run(async move {
        let files = listing.await?;
        let writer = Writer::default().i32(files.len() as i32);
        let written = files.iter().fold(writer, |writer, Listed { path, bytes }| {
            writer.text(path.as_bytes()).version(Version(*bytes))
        });
        Ok(written.finish())
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_store(
    vault: &FlowVault,
    path: Items<u8>,
    contents: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let contents = unsafe { contents.to_bytes() };
    completion.run(vault.0.clone().store(told(&path), contents))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_delete(
    vault: &FlowVault,
    path: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    completion.run(vault.0.clone().delete(told(&path)))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_demolish(
    vault: &FlowVault,
    url: Items<u8>,
    deleted: *mut i32,
    completion: RawCompletion,
) -> u64 {
    let count = move || {
        if let Some(deleted) = unsafe { deleted.as_mut() } {
            *deleted += 1;
        }
    };
    completion.run(vault.0.clone().demolish(told(&url), count))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_read(
    vault: &FlowVault,
    path: Items<u8>,
    offset: i64,
    bytes: i64,
    completion: RawCompletion,
) -> u64 {
    let (vault, path) = (vault.0.clone(), told(&path));
    completion.run(async move {
        let object = vault.object(&path);
        vault.bucket().read(&object, offset, bytes).await
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_vault_bytes(
    vault: &FlowVault,
    path: Items<u8>,
    completion: RawCompletion,
) -> u64 {
    let (vault, path) = (vault.0.clone(), told(&path));
    completion.run(async move { vault.bucket().bytes_of(&vault.object(&path)).await })
}

#[repr(C)]
pub struct RawReadCache {
    is_enabled: i32,
    block_bytes: i32,
    blocks_ahead: i32,
    reads: i32,
    blocks: i32,
}

#[exported]
pub extern "C-unwind" fn crustacean_vault_read_cache(vault: &FlowVault) -> RawReadCache {
    let knobs = &vault.0.bucket().endpoint.address.knobs;
    RawReadCache {
        is_enabled: knobs[Knob::EnableReadCache],
        block_bytes: knobs[Knob::ReadBlockSize],
        blocks_ahead: knobs[Knob::ReadAheadBlocks],
        reads: knobs[Knob::ConcurrentReadsPerFile],
        blocks: knobs[Knob::ReadCacheBlocksPerFile],
    }
}

pub struct FlowUpload(Rc<Upload<FlowStore>>);

#[exported]
pub unsafe extern "C-unwind" fn crustacean_upload_start(
    vault: &FlowVault,
    path: Items<u8>,
) -> *mut FlowUpload {
    let upload = vault.0.upload(&told(&path));
    Box::into_raw(Box::new(FlowUpload(Rc::new(upload))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_upload_drop(upload: *mut FlowUpload) {
    let FlowUpload(upload) = *unsafe { Box::from_raw(upload) };
    upload.abandon();
}

#[exported]
pub extern "C-unwind" fn crustacean_upload_bytes(upload: &FlowUpload) -> i64 {
    upload.0.bytes()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_upload_write(
    upload: &FlowUpload,
    contents: Items<u8>,
    offset: i64,
    completion: RawCompletion,
) -> u64 {
    let (upload, contents) = (upload.0.clone(), unsafe { contents.to_bytes() });
    let accepted = upload.accept(offset, contents.len());
    completion.run(async move {
        accepted?;
        upload.write(contents).await
    })
}

#[exported]
pub extern "C-unwind" fn crustacean_upload_finish(
    upload: &FlowUpload,
    completion: RawCompletion,
) -> u64 {
    completion.run(upload.0.finish())
}

#[repr(C)]
pub struct RawAddressView {
    host: Items<u8>,
    service: Items<u8>,
    region: Items<u8>,
    resource: Items<u8>,
    proxy_host: Items<u8>,
    proxy_service: Items<u8>,
    key: Items<u8>,
    secret: Items<u8>,
    token: Items<u8>,
    has_credentials: i32,
    knobs: BlobKnobs,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_store_address_read(
    url: Items<u8>,
    proxy: Items<u8>,
    refuse: extern "C-unwind" fn(*mut c_void, Items<u8>),
    context: *mut c_void,
) -> Outcome {
    let threshold = FlowThreshold::open();
    let (url, proxy) = (told(&url), unsafe { given_proxy(&proxy) });
    read_address(&HOST, &url, threshold.reading(proxy.as_deref()))
        .map(|located| Box::into_raw(Box::new(located)) as u64)
        .map_err(|explanation| {
            refuse(context, explanation.as_bytes().into());
            INVALID_ADDRESS
        })
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_store_address_drop(located: *mut c_void) {
    drop(unsafe { Box::from_raw(located.cast::<Located>()) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_store_address_view(
    located: *const c_void,
) -> RawAddressView {
    let Located {
        address, resource, ..
    } = unsafe { &*located.cast::<Located>() };
    let credentials = address.credentials.as_ref();
    let part = |part: fn(&Credentials) -> &String| {
        credentials
            .map(|credentials| part(credentials).as_bytes())
            .into()
    };
    let proxy = address.proxy.as_ref();
    RawAddressView {
        host: address.destination.host.as_bytes().into(),
        service: address.destination.service.as_bytes().into(),
        region: address.region.as_bytes().into(),
        resource: resource.as_bytes().into(),
        proxy_host: proxy.map(|proxy| proxy.host.as_bytes()).into(),
        proxy_service: proxy.map(|proxy| proxy.service.as_bytes()).into(),
        key: part(|credentials| &credentials.key),
        secret: part(|credentials| &credentials.secret),
        token: part(|credentials| &credentials.token),
        has_credentials: credentials.is_some().into(),
        knobs: address.knobs,
    }
}

#[repr(C)]
pub struct RawSigning {
    verb: Items<u8>,
    resource: Items<u8>,
    region: Items<u8>,
    key: Items<u8>,
    secret: Items<u8>,
    epochs: i64,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_sign_fourth(
    signing: RawSigning,
    headers: Items<Items<u8>>,
    set: extern "C-unwind" fn(*mut c_void, Items<u8>, Items<u8>),
    context: *mut c_void,
) {
    let given = unsafe { headers.to_keys() };
    let (pairs, _) = given.as_chunks();
    let mut headers = pairs
        .iter()
        .fold(Headers::default(), |mut headers, [name, value]| {
            headers.set(name.clone(), value.clone());
            headers
        });
    let credentials = Credentials {
        key: told(&signing.key),
        secret: told(&signing.secret),
        token: String::new(),
    };
    let verb = Verb::parse(unsafe { signing.verb.as_slice() }).unwrap_or(Verb::Get);
    Signing {
        credentials: &credentials,
        region: &told(&signing.region),
        verb,
        resource: &told(&signing.resource),
        moment: Utc::at(signing.epochs),
    }
    .sign(Signature::Fourth, &mut headers);
    headers
        .iter()
        .for_each(|(name, value)| set(context, name.as_ref().into(), value.as_ref().into()));
}

#[exported]
pub extern "C-unwind" fn crustacean_pools_count() -> usize {
    POOLS.with(|pools| pools.count())
}

#[exported]
pub extern "C-unwind" fn crustacean_pools_connections() -> usize {
    POOLS.with(|pools| pools.connections())
}
