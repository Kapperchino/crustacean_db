use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_backup::file::{
    decoding::{SealedBlock, Unsealer},
    encrypted::{CipherKeys, Frame, Freshness, Sealed, VECTOR_BYTES, Vault},
};
use crustacean_backup::{
    container::shelf::Contents,
    file::{
        depot::{
            Account, Archive, Block, Configuration, Consistency, Depot, Depth, Encryption, Keeper,
            KeyMap, Knobs, Manifest, Order, Persistence, RangeFileName, Registry, Restorable, Shop,
            Source, Tenancy, Tenants, Wanted, Workers,
        },
        restoring::records::{FileKind, RestoreFile},
        submission::Place,
    },
    keys::INVALID,
    local_time::LocalTime,
    task_bucket::{
        milestone::Milestones,
        workshop::{Tally, Workshop},
    },
    uid::Uid,
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_management::office::Office;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_tenancy::roster::{Census, Mode, Roster};
use futures::{FutureExt, TryFutureExt, future::ready};

use crate::{
    backup_worker::{FlowContainer, FlowLogFile},
    database::{FlowDatabase, FlowTransaction, RawDatabase, RawTransaction},
    file_agency::RawPlace,
    flow::{Outcome, RawOperation, Text, fetched, finished, started},
    host::FlowHost,
    management::OFFICE,
    memory::{Collector, Items, Span, collected, flagged},
    task_bucket::{FlowCraft, FlowTask, FlowWorkshop},
};

const SYSTEM: u8 = 0xff;
const NO_TENANT: i64 = -1;
const TENANT_COUNTERS: usize = 6;

type RawContainer = c_void;
type RawVault = c_void;
type RawCipherPair = c_void;
type RawCipherKey = c_void;
type RawSource = c_void;
type RawRestorable = c_void;
type RawAccount = c_void;

#[repr(C)]
struct RawOrder {
    index: i32,
    tag: Items<u8>,
    place: RawPlace,
    version: i64,
    range: Span,
    added: Items<u8>,
    removed: Items<u8>,
}

#[repr(C)]
struct RawRangeFileName {
    snapshot_begin: i64,
    files_before: i64,
    version: i64,
    block_bytes: i64,
}

#[repr(C)]
struct RawRestoreGoal {
    version: i64,
    begin: i64,
    ranges: Items<Span>,
    logs_only: i32,
}

#[repr(C)]
struct RawRestoreFile {
    version: i64,
    name: Items<u8>,
    is_range: i32,
    bytes: i64,
    block_bytes: i64,
    end: i64,
}

impl From<RawRestoreFile> for RestoreFile {
    fn from(file: RawRestoreFile) -> Self {
        Self {
            version: Version(file.version),
            name: unsafe { file.name.to_bytes() },
            kind: flagged(file.is_range, FileKind::Range, FileKind::Log),
            bytes: file.bytes,
            block_bytes: file.block_bytes,
            end: Version(file.end),
        }
    }
}

#[repr(C)]
struct RawManifest {
    files: Items<Items<u8>>,
    ranges: Items<Span>,
    bytes: i64,
    includes_key_map: i32,
}

unsafe extern "C-unwind" {
    fn crustacean_file_knobs() -> Knobs;
    fn crustacean_file_read_limit() -> i32;
    fn crustacean_file_meet_agent();
    fn crustacean_file_explain(outcome: Outcome) -> *mut c_void;
    fn crustacean_file_database_of(transaction: *mut RawTransaction) -> *mut RawDatabase;
    fn crustacean_file_configuration(database: *mut RawDatabase) -> *mut RawOperation;
    fn crustacean_file_enable_workers(database: *mut RawDatabase) -> *mut RawOperation;
    fn crustacean_file_tenants_disabled(database: *mut RawDatabase) -> i32;
    fn crustacean_file_most_tenants() -> i32;
    fn crustacean_file_archive_open(described: Items<u8>) -> Outcome;
    fn crustacean_file_archive_description(container: *const RawContainer) -> *mut c_void;
    fn crustacean_file_archive_create(container: *const RawContainer) -> *mut RawOperation;
    fn crustacean_file_standard_ranges(ranges: Collector<Span>);
    fn crustacean_file_archive_open_place(place: RawPlace) -> Outcome;
    fn crustacean_file_archive_place(container: *const RawContainer, texts: Collector<Items<u8>>);
    fn crustacean_file_archive_describe(
        container: *const RawContainer,
        is_deep: i32,
    ) -> *mut RawOperation;
    fn crustacean_file_account_date(
        account: *mut RawAccount,
        database: *mut RawDatabase,
    ) -> *mut RawOperation;
    fn crustacean_file_account_text(account: *const RawAccount) -> *mut c_void;
    fn crustacean_file_account_last_restorable(account: *const RawAccount) -> i64;
    fn crustacean_file_account_logs_end(account: *const RawAccount) -> i64;
    fn crustacean_file_account_drop(account: *mut RawAccount);
    fn crustacean_file_order_text(order: RawOrder) -> *mut c_void;
    fn crustacean_file_archive_through_proxy(container: *const RawContainer) -> Outcome;
    fn crustacean_file_archive_read(
        container: *const RawContainer,
        name: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_file_archive_restorable(
        container: *const RawContainer,
        goal: RawRestoreGoal,
    ) -> *mut RawOperation;
    fn crustacean_file_restorable_begin(found: *const RawRestorable) -> i64;
    fn crustacean_file_restorable_files(
        found: *const RawRestorable,
        files: Collector<RawRestoreFile>,
    );
    fn crustacean_file_restorable_drop(found: *mut RawRestorable);
    fn crustacean_file_release(source: *mut RawSource);
    fn crustacean_file_source_name(source: *mut RawSource) -> *mut c_void;
    fn crustacean_file_source_size(source: *mut RawSource) -> *mut RawOperation;
    fn crustacean_file_source_read(
        source: *mut RawSource,
        offset: i64,
        bytes: i64,
        uninterrupted: i32,
    ) -> *mut RawOperation;
    fn crustacean_file_archive_create_log(
        container: *const RawContainer,
        begin: i64,
        end: i64,
        block_bytes: i64,
    ) -> *mut RawOperation;
    fn crustacean_file_archive_create_range(
        container: *const RawContainer,
        name: RawRangeFileName,
    ) -> *mut RawOperation;
    fn crustacean_file_archive_conclude(
        container: *const RawContainer,
        manifest: RawManifest,
    ) -> *mut RawOperation;
    fn crustacean_file_vault_open(database: *mut RawDatabase) -> *mut RawVault;
    fn crustacean_file_vault_drop(vault: *mut RawVault);
    fn crustacean_file_vault_latest(vault: *const RawVault, domain: i64) -> *mut RawOperation;
    fn crustacean_file_vault_options() -> *mut c_void;
    fn crustacean_file_vault_header_bytes() -> u32;
    fn crustacean_file_vault_vector(vector: *mut u8);
    fn crustacean_file_vault_seal(
        text: *const RawCipherKey,
        header: *const RawCipherKey,
        vector: Items<u8>,
        payload: Items<u8>,
    ) -> Outcome;
    fn crustacean_file_vault_domain(options: Items<u8>, header: Items<u8>) -> Outcome;
    fn crustacean_file_vault_find(
        vault: *const RawVault,
        options: Items<u8>,
        header: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_file_vault_unseal(
        keys: *const RawCipherPair,
        options: Items<u8>,
        header: Items<u8>,
        payload: Items<u8>,
    ) -> Outcome;
    fn crustacean_file_cipher_pair_text(pair: *const RawCipherPair) -> *mut RawCipherKey;
    fn crustacean_file_cipher_pair_header(pair: *const RawCipherPair) -> *mut RawCipherKey;
    fn crustacean_file_cipher_pair_drop(pair: *mut RawCipherPair);
    fn crustacean_file_cipher_key_drop(key: *mut RawCipherKey);
    fn crustacean_file_cipher_key_stale(key: *const RawCipherKey) -> i32;
    fn crustacean_file_cipher_key_domain(key: *const RawCipherKey) -> i64;
}

pub fn read_limit() -> i32 {
    unsafe { crustacean_file_read_limit() }
}

pub fn explained(fault: Fault) -> String {
    lossy(unsafe { crustacean_file_explain(fault.into()) })
}

pub fn configuration_of(database: &FlowDatabase) -> Operation<Configuration> {
    started(unsafe { crustacean_file_configuration(database.raw()) })
        .map_ok(|packed| Configuration {
            tenancy: match packed / 2 % 2 {
                0 => Tenancy::Other,
                _ => Tenancy::Required,
            },
            workers: match packed % 2 {
                0 => Workers::Disabled,
                _ => Workers::Enabled,
            },
            encryption: match packed / 4 {
                0 => Encryption::Off,
                1 => Encryption::ClusterAware,
                _ => Encryption::DomainAware,
            },
        })
        .boxed_local()
}

pub fn dated(epochs: i64) -> String {
    LocalTime(epochs).to_string()
}

pub fn lossy(text: *mut c_void) -> String {
    String::from_utf8_lossy(&Text::received(text).to_vec()).into_owned()
}

pub fn database_of(transaction: &FlowTransaction) -> FlowDatabase {
    let database = NonNull::new(unsafe { crustacean_file_database_of(transaction.raw()) });
    unsafe { FlowDatabase::retained(database.expect("a transaction has a database")) }
}

pub fn standard_ranges() -> Vec<KeyRange> {
    collected(|ranges| unsafe { crustacean_file_standard_ranges(ranges) })
}

#[derive(Clone)]
pub struct FlowCensus {
    host: FlowHost,
    database: FlowDatabase,
}

impl Hosted for FlowCensus {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }
}

impl Census for FlowCensus {
    type Database = FlowDatabase;

    fn database(&self) -> &FlowDatabase {
        &self.database
    }

    fn mode(&self) -> Mode {
        let disabled = unsafe { crustacean_file_tenants_disabled(self.database.raw()) };
        flagged(disabled, Mode::Disabled, Mode::Enabled)
    }

    fn most_tenants(&self) -> usize {
        (unsafe { crustacean_file_most_tenants() }) as usize
    }
}

#[derive(Clone)]
pub struct FlowTenants(Roster<FlowCensus>);

async fn require_tenant(roster: Roster<FlowCensus>, tenant: i64) -> Result<(), Fault> {
    let found = roster.find(tenant).await?;
    found
        .map(drop)
        .ok_or_else(|| Fault::violated("a restored key belongs to a tenant"))
}

impl Tenants for FlowTenants {
    fn check(&self, key: &[u8]) -> Operation<()> {
        match key.first() {
            Some(&SYSTEM) => ready(Ok(())).boxed_local(),
            _ => {
                let prefix = key.first_chunk();
                let tenant = prefix.map_or(NO_TENANT, |prefix| i64::from_be_bytes(*prefix));
                require_tenant(self.0.clone(), tenant).boxed_local()
            }
        }
    }

    fn knows(&self, tenant: i64) -> Operation<Option<()>> {
        let roster = self.0.clone();
        async move { roster.find(tenant).await.map(|found| found.map(drop)) }.boxed_local()
    }
}

pub struct FlowSource(*mut RawSource);

impl FlowSource {
    pub fn received(source: u64) -> Self {
        Self(source as *mut RawSource)
    }

    fn raw(&self) -> *mut RawSource {
        self.0
    }
}

impl Drop for FlowSource {
    fn drop(&mut self) {
        unsafe { crustacean_file_release(self.0) };
    }
}

impl Source for FlowSource {
    fn name(&self) -> String {
        String::from_utf8_lossy(&text(unsafe { crustacean_file_source_name(self.raw()) }))
            .into_owned()
    }

    fn read(&self, Block { offset, bytes }: Block, persistence: Persistence) -> Operation<Bytes> {
        let uninterrupted = match persistence {
            Persistence::Abandonable => 0,
            Persistence::Uninterrupted => 1,
        };
        fetched(unsafe { crustacean_file_source_read(self.raw(), offset, bytes, uninterrupted) })
            .map_ok(Bytes::from)
            .boxed_local()
    }
}

impl Contents for FlowSource {
    fn size(&self) -> Operation<i64> {
        started(unsafe { crustacean_file_source_size(self.raw()) })
            .map_ok(|size| size as i64)
            .boxed_local()
    }

    fn name(&self) -> String {
        Source::name(self)
    }

    fn read(&self, offset: i64, bytes: i64) -> Operation<Bytes> {
        Source::read(self, Block { offset, bytes }, Persistence::Uninterrupted)
    }
}

struct FlowRestorable(*mut RawRestorable);

impl Drop for FlowRestorable {
    fn drop(&mut self) {
        unsafe { crustacean_file_restorable_drop(self.0) };
    }
}

impl From<FlowRestorable> for Restorable {
    fn from(found: FlowRestorable) -> Self {
        let files: Vec<RestoreFile> =
            collected(|files| unsafe { crustacean_file_restorable_files(found.0, files) });
        let (ranges, logs) = files
            .into_iter()
            .partition(|file| file.kind == FileKind::Range);
        Self {
            snapshot_begin: Version(unsafe { crustacean_file_restorable_begin(found.0) }),
            ranges,
            logs,
        }
    }
}

#[derive(Clone)]
pub struct FlowArchive(FlowContainer);

impl TryFrom<Outcome> for FlowArchive {
    type Error = Fault;

    fn try_from(opened: Outcome) -> Result<Self, Fault> {
        NonNull::new(opened.result()? as *mut RawContainer)
            .map(|container| Self(FlowContainer::received(container)))
            .ok_or_else(|| Fault::violated("an opened container is allocated"))
    }
}

pub struct FlowAccount(*mut RawAccount);

impl Drop for FlowAccount {
    fn drop(&mut self) {
        unsafe { crustacean_file_account_drop(self.0) };
    }
}

fn known(version: i64) -> Option<Version> {
    Some(Version(version)).filter(|version| *version != INVALID)
}

impl Account<FlowDatabase> for FlowAccount {
    fn date(&self, database: &FlowDatabase) -> Operation<()> {
        finished(unsafe { crustacean_file_account_date(self.0, database.raw()) })
    }

    fn text(&self) -> String {
        lossy(unsafe { crustacean_file_account_text(self.0) })
    }

    fn last_restorable(&self) -> Option<Version> {
        known(unsafe { crustacean_file_account_last_restorable(self.0) })
    }

    fn logs_end(&self) -> Option<Version> {
        known(unsafe { crustacean_file_account_logs_end(self.0) })
    }
}

impl Archive for FlowArchive {
    type File = FlowLogFile;
    type Source = FlowSource;
    type Account = FlowAccount;
    type Database = FlowDatabase;

    fn place(&self) -> Place {
        let texts: Vec<Bytes> =
            collected(|texts| unsafe { crustacean_file_archive_place(self.0.raw(), texts) });
        let mut texts = texts.into_iter();
        Place {
            url: texts.next().unwrap_or_default(),
            proxy: texts.next(),
            key_file: None,
        }
    }

    fn description(&self) -> Bytes {
        text(unsafe { crustacean_file_archive_description(self.0.raw()) })
    }

    fn create(&self) -> Operation<()> {
        finished(unsafe { crustacean_file_archive_create(self.0.raw()) })
    }

    fn describe(&self, depth: Depth) -> Operation<FlowAccount> {
        let is_deep = match depth {
            Depth::Surface => 0,
            Depth::Deep => 1,
        };
        started(unsafe { crustacean_file_archive_describe(self.0.raw(), is_deep) })
            .map_ok(|account| FlowAccount(account as *mut RawAccount))
            .boxed_local()
    }

    fn through_proxy(&self) -> Result<Self, Fault> {
        unsafe { crustacean_file_archive_through_proxy(self.0.raw()) }.try_into()
    }

    fn open(&self, name: &Bytes) -> Operation<FlowSource> {
        started(unsafe { crustacean_file_archive_read(self.0.raw(), name.as_ref().into()) })
            .map_ok(FlowSource::received)
            .boxed_local()
    }

    fn restorable(&self, wanted: Wanted<'_>) -> Operation<Option<Restorable>> {
        let ranges: Vec<Span> = wanted.ranges.iter().map(Span::from).collect();
        let goal = RawRestoreGoal {
            version: wanted.version.0,
            begin: wanted.begin.0,
            ranges: ranges.as_slice().into(),
            logs_only: match wanted.consistency {
                Consistency::LogsOnly => 1,
                Consistency::Complete => 0,
            },
        };
        started(unsafe { crustacean_file_archive_restorable(self.0.raw(), goal) })
            .map_ok(|found| match found {
                0 => None,
                found => Some(FlowRestorable(found as *mut RawRestorable).into()),
            })
            .boxed_local()
    }

    fn create_log(&self, begin: Version, end: Version, block_bytes: i64) -> Operation<FlowLogFile> {
        started(unsafe {
            crustacean_file_archive_create_log(self.0.raw(), begin.0, end.0, block_bytes)
        })
        .map_ok(FlowLogFile::received)
        .boxed_local()
    }

    fn create_range(&self, name: RangeFileName) -> Operation<FlowLogFile> {
        let name = RawRangeFileName {
            snapshot_begin: name.snapshot_begin.0,
            files_before: name.files_before,
            version: name.version.0,
            block_bytes: name.block_bytes,
        };
        started(unsafe { crustacean_file_archive_create_range(self.0.raw(), name) })
            .map_ok(FlowLogFile::received)
            .boxed_local()
    }

    fn conclude_snapshot(&self, manifest: &Manifest) -> Operation<()> {
        let files: Vec<Items<u8>> = manifest
            .files
            .iter()
            .map(|file| file.as_ref().into())
            .collect();
        let ranges: Vec<Span> = manifest.ranges.iter().map(Span::from).collect();
        let manifest = RawManifest {
            files: files.as_slice().into(),
            ranges: ranges.as_slice().into(),
            bytes: manifest.bytes,
            includes_key_map: match manifest.key_map {
                KeyMap::Included => 1,
                KeyMap::Omitted => 0,
            },
        };
        finished(unsafe { crustacean_file_archive_conclude(self.0.raw(), manifest) })
    }
}

pub struct FlowCipherKey(*mut RawCipherKey);

impl Drop for FlowCipherKey {
    fn drop(&mut self) {
        unsafe { crustacean_file_cipher_key_drop(self.0) };
    }
}

struct FlowCipherPair(*mut RawCipherPair);

impl Drop for FlowCipherPair {
    fn drop(&mut self) {
        unsafe { crustacean_file_cipher_pair_drop(self.0) };
    }
}

impl From<FlowCipherPair> for CipherKeys<Rc<FlowCipherKey>> {
    fn from(pair: FlowCipherPair) -> Self {
        let [text, header] = unsafe {
            [
                crustacean_file_cipher_pair_text(pair.0),
                crustacean_file_cipher_pair_header(pair.0),
            ]
        }
        .map(|key| Rc::new(FlowCipherKey(key)));
        Self { text, header }
    }
}

pub struct FlowVault(*mut RawVault);

impl Drop for FlowVault {
    fn drop(&mut self) {
        unsafe { crustacean_file_vault_drop(self.0) };
    }
}

impl Vault for FlowVault {
    type Key = Rc<FlowCipherKey>;

    fn latest(&self, domain: i64) -> Operation<CipherKeys<Self::Key>> {
        started(unsafe { crustacean_file_vault_latest(self.0, domain) })
            .map_ok(|pair| FlowCipherPair(pair as *mut RawCipherPair).into())
            .boxed_local()
    }

    fn freshness(&self, key: &Self::Key) -> Freshness {
        match unsafe { crustacean_file_cipher_key_stale(key.0) } {
            0 => Freshness::Fresh,
            _ => Freshness::Stale,
        }
    }

    fn domain(&self, key: &Self::Key) -> i64 {
        unsafe { crustacean_file_cipher_key_domain(key.0) }
    }

    fn vector(&self) -> [u8; VECTOR_BYTES] {
        let mut vector = [0; VECTOR_BYTES];
        unsafe { crustacean_file_vault_vector(vector.as_mut_ptr()) };
        vector
    }

    fn frame(&self) -> Frame {
        Frame {
            options: text(unsafe { crustacean_file_vault_options() }),
            header_bytes: unsafe { crustacean_file_vault_header_bytes() } as usize,
        }
    }

    fn seal(
        &self,
        keys: &CipherKeys<Self::Key>,
        vector: &[u8; VECTOR_BYTES],
        payload: &[u8],
    ) -> Result<Sealed, Fault> {
        let sealed = unsafe {
            crustacean_file_vault_seal(
                keys.text.0,
                keys.header.0,
                vector.as_slice().into(),
                payload.into(),
            )
        }
        .result()?;
        let mut header = text(sealed as *mut c_void);
        let payload = header.split_off(header.len() - payload.len());
        Ok(Sealed { header, payload })
    }
}

impl Unsealer for FlowVault {
    fn domain(&self, sealed: &SealedBlock) -> Result<i64, Fault> {
        let (options, header) = (sealed.options.as_ref(), sealed.header.as_ref());
        unsafe { crustacean_file_vault_domain(options.into(), header.into()) }
            .result()
            .map(|domain| domain as i64)
    }

    fn unseal(&self, sealed: SealedBlock) -> Operation<Bytes> {
        let (options, header) = (sealed.options.as_ref(), sealed.header.as_ref());
        let found =
            started(unsafe { crustacean_file_vault_find(self.0, options.into(), header.into()) });
        async move {
            let keys = FlowCipherPair(found.await? as *mut RawCipherPair);
            let opened = unsafe {
                crustacean_file_vault_unseal(
                    keys.0,
                    sealed.options.as_ref().into(),
                    sealed.header.as_ref().into(),
                    sealed.payload.as_ref().into(),
                )
            };
            Ok(text(opened.result()? as *mut c_void))
        }
        .boxed_local()
    }
}

pub struct FlowRegistry;

impl Registry<FlowDatabase> for FlowRegistry {
    type Tenants = FlowTenants;
    type Vault = FlowVault;

    fn configuration(&self, database: &FlowDatabase) -> Operation<Configuration> {
        configuration_of(database)
    }

    fn tenants(&self, database: &FlowDatabase) -> Operation<FlowTenants> {
        let host = FlowHost {
            id: OFFICE.unique_id().0,
        };
        (0..TENANT_COUNTERS).for_each(|_| {
            OFFICE.unique_id();
        });
        let census = FlowCensus {
            host,
            database: database.clone(),
        };
        Roster::open(census).map_ok(FlowTenants).boxed_local()
    }

    fn vault(&self, database: &FlowDatabase) -> FlowVault {
        FlowVault(unsafe { crustacean_file_vault_open(database.raw()) })
    }
}

fn text(text: *mut c_void) -> Bytes {
    Text::received(text).to_vec().into()
}

pub struct PlaceTexts {
    proxy: Vec<Items<u8>>,
    key_file: Vec<Items<u8>>,
}

impl From<&Place> for PlaceTexts {
    fn from(place: &Place) -> Self {
        let listed = |text: &Option<Bytes>| text.iter().map(|text| text.as_ref().into()).collect();
        Self {
            proxy: listed(&place.proxy),
            key_file: listed(&place.key_file),
        }
    }
}

impl PlaceTexts {
    pub fn raw(&self, place: &Place) -> RawPlace {
        RawPlace {
            url: place.url.as_ref().into(),
            proxy: self.proxy.as_slice().into(),
            key_file: self.key_file.as_slice().into(),
        }
    }
}

#[derive(Clone)]
pub struct FlowDepot {
    workshop: FlowWorkshop,
    knobs: Knobs,
    milestones: Rc<Milestones>,
}

impl FlowDepot {
    pub fn open(workshop: FlowWorkshop) -> Shop<Self> {
        Shop {
            bucket: Rc::new(workshop.bucket()),
            depot: Self {
                knobs: unsafe { crustacean_file_knobs() },
                milestones: Rc::new(workshop.milestones()),
                workshop,
            },
        }
    }
}

impl Workshop for FlowDepot {
    type Host = FlowHost;
    type Database = FlowDatabase;
    type Task = FlowTask;
    type Craft = FlowCraft;

    fn host(&self) -> &FlowHost {
        self.workshop.host()
    }

    fn unique_id(&self) -> Uid {
        self.workshop.unique_id()
    }

    fn row_limit(&self) -> usize {
        self.workshop.row_limit()
    }

    fn blank_task(&self) -> FlowTask {
        self.workshop.blank_task()
    }

    fn craft(&self, kind: Option<&Bytes>) -> Result<Option<FlowCraft>, Fault> {
        self.workshop.craft(kind)
    }

    fn count(&self, tally: Tally) {
        self.workshop.count(tally);
    }

    fn publish_tallies(&self) {
        self.workshop.publish_tallies();
    }
}

impl Keeper for FlowDepot {
    fn read_limit(&self) -> i32 {
        read_limit()
    }

    fn row_bytes(&self) -> i64 {
        self.knobs.row_bytes
    }

    fn milestones(&self) -> &Milestones {
        &self.milestones
    }

    fn explain(&self, fault: Fault) -> String {
        explained(fault)
    }

    fn dated(&self, epochs: i64) -> String {
        dated(epochs)
    }

    fn database_of(&self, transaction: &FlowTransaction) -> FlowDatabase {
        database_of(transaction)
    }
}

impl Registry<FlowDatabase> for FlowDepot {
    type Tenants = FlowTenants;
    type Vault = FlowVault;

    fn configuration(&self, database: &FlowDatabase) -> Operation<Configuration> {
        FlowRegistry.configuration(database)
    }

    fn tenants(&self, database: &FlowDatabase) -> Operation<FlowTenants> {
        FlowRegistry.tenants(database)
    }

    fn vault(&self, database: &FlowDatabase) -> FlowVault {
        FlowRegistry.vault(database)
    }
}

impl Depot for FlowDepot {
    type Archive = FlowArchive;

    fn knobs(&self) -> &Knobs {
        &self.knobs
    }

    fn meet_agent(&self) {
        unsafe { crustacean_file_meet_agent() };
    }

    fn archive(&self, described: &Bytes) -> Result<FlowArchive, Fault> {
        unsafe { crustacean_file_archive_open(described.as_ref().into()) }.try_into()
    }

    fn open(&self, place: &Place) -> Result<FlowArchive, Fault> {
        let texts = PlaceTexts::from(place);
        unsafe { crustacean_file_archive_open_place(texts.raw(place)) }.try_into()
    }

    fn order_text(&self, order: &Order<'_>) -> Bytes {
        let texts = PlaceTexts::from(order.place);
        let order = RawOrder {
            index: order.index,
            tag: order.tag.as_ref().into(),
            place: texts.raw(order.place),
            version: order.version.0,
            range: order.range.into(),
            added: order.moving.added.as_ref().into(),
            removed: order.moving.removed.as_ref().into(),
        };
        text(unsafe { crustacean_file_order_text(order) }).into()
    }

    fn standard_ranges(&self) -> Vec<KeyRange> {
        standard_ranges()
    }

    fn enable_workers(&self, database: &FlowDatabase) -> Operation<()> {
        finished(unsafe { crustacean_file_enable_workers(database.raw()) })
    }
}
