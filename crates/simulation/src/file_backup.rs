use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    file::{
        craft::FileCraft,
        depot::{
            Archive, Configuration, Depot, Encryption, KeyMap, Knobs, Manifest, RangeFileName,
            Sealer, Shop, Workers,
        },
    },
    task_bucket::{
        milestone::Milestones,
        workshop::{Tally, Workshop},
    },
    uid::Uid,
};
use crustacean_core::version::Version;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    backup_worker::{FlowContainer, FlowLogFile},
    database::{FlowDatabase, FlowTransaction, RawDatabase, RawTransaction},
    flow::{Outcome, RawOperation, Text, finished, started},
    host::FlowHost,
    memory::{Items, Span},
    task_bucket::{FlowCraft, FlowTask, FlowWorkshop},
};

type RawContainer = c_void;
type RawTenants = c_void;
type RawSealer = c_void;

#[repr(C)]
struct RawRangeFileName {
    snapshot_begin: i64,
    files_before: i64,
    version: i64,
    block_bytes: i64,
}

#[repr(C)]
struct RawManifest {
    files: Items<Items<u8>>,
    ranges: Items<Span>,
    bytes: i64,
    includes_key_map: i32,
}

#[derive(Clone, Copy)]
#[repr(i32)]
enum RawEncryption {
    Off,
    ClusterAware,
    DomainAware,
}

impl From<Encryption> for RawEncryption {
    fn from(encryption: Encryption) -> Self {
        match encryption {
            Encryption::Off => Self::Off,
            Encryption::ClusterAware => Self::ClusterAware,
            Encryption::DomainAware => Self::DomainAware,
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_file_ports() -> i32;
    fn crustacean_file_knobs() -> Knobs;
    fn crustacean_file_read_limit() -> i32;
    fn crustacean_file_meet_agent();
    fn crustacean_file_explain(outcome: Outcome) -> *mut c_void;
    fn crustacean_file_database_of(transaction: *mut RawTransaction) -> *mut RawDatabase;
    fn crustacean_file_configuration(database: *mut RawDatabase) -> *mut RawOperation;
    fn crustacean_file_enable_workers(database: *mut RawDatabase) -> *mut RawOperation;
    fn crustacean_file_tenants(database: *mut RawDatabase) -> *mut RawOperation;
    fn crustacean_file_tenants_clone(tenants: *const RawTenants) -> *mut RawTenants;
    fn crustacean_file_tenants_drop(tenants: *mut RawTenants);
    fn crustacean_file_archive_open(described: Items<u8>) -> Outcome;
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
    fn crustacean_file_sealer_open(
        database: *mut RawDatabase,
        encryption: RawEncryption,
        tenants: *const RawTenants,
        file: *const c_void,
        block_bytes: i64,
    ) -> *mut RawSealer;
    fn crustacean_file_sealer_drop(sealer: *mut RawSealer);
    fn crustacean_file_sealer_write_key(
        sealer: *mut RawSealer,
        key: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_file_sealer_write_row(
        sealer: *mut RawSealer,
        key: Items<u8>,
        value: Items<u8>,
    ) -> *mut RawOperation;
    fn crustacean_file_sealer_pad(sealer: *mut RawSealer) -> *mut RawOperation;
    fn crustacean_file_sealer_finish(sealer: *mut RawSealer) -> *mut RawOperation;
}

pub fn ported_craft(kind: &[u8]) -> Option<FileCraft> {
    FileCraft::named(kind).filter(|_| unsafe { crustacean_file_ports() } != 0)
}

pub struct FlowTenants(*mut RawTenants);

impl Clone for FlowTenants {
    fn clone(&self) -> Self {
        Self(unsafe { crustacean_file_tenants_clone(self.0) })
    }
}

impl Drop for FlowTenants {
    fn drop(&mut self) {
        unsafe { crustacean_file_tenants_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowArchive(FlowContainer);

impl Archive for FlowArchive {
    type File = FlowLogFile;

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

pub struct FlowSealer(*mut RawSealer);

impl Drop for FlowSealer {
    fn drop(&mut self) {
        unsafe { crustacean_file_sealer_drop(self.0) };
    }
}

impl Sealer<FlowLogFile> for FlowSealer {
    fn write_key(&self, key: &Bytes) -> Operation<()> {
        finished(unsafe { crustacean_file_sealer_write_key(self.0, key.as_ref().into()) })
    }

    fn write_row(&self, key: &Bytes, value: &Bytes) -> Operation<()> {
        finished(unsafe {
            crustacean_file_sealer_write_row(self.0, key.as_ref().into(), value.as_ref().into())
        })
    }

    fn pad(&self) -> Operation<()> {
        finished(unsafe { crustacean_file_sealer_pad(self.0) })
    }

    fn finish(&self) -> Operation<()> {
        finished(unsafe { crustacean_file_sealer_finish(self.0) })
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

impl Depot for FlowDepot {
    type Archive = FlowArchive;
    type Tenants = FlowTenants;
    type Sealer = FlowSealer;

    fn knobs(&self) -> &Knobs {
        &self.knobs
    }

    fn read_limit(&self) -> i32 {
        unsafe { crustacean_file_read_limit() }
    }

    fn milestones(&self) -> &Milestones {
        &self.milestones
    }

    fn meet_agent(&self) {
        unsafe { crustacean_file_meet_agent() };
    }

    fn explain(&self, fault: Fault) -> String {
        let text = Text::received(unsafe { crustacean_file_explain(fault.into()) });
        String::from_utf8_lossy(&text.to_vec()).into_owned()
    }

    fn database_of(&self, transaction: &FlowTransaction) -> FlowDatabase {
        let database = NonNull::new(unsafe { crustacean_file_database_of(transaction.raw()) });
        unsafe { FlowDatabase::retained(database.expect("a transaction has a database")) }
    }

    fn archive(&self, described: &Bytes) -> Result<FlowArchive, Fault> {
        let opened = unsafe { crustacean_file_archive_open(described.as_ref().into()) }.result()?;
        NonNull::new(opened as *mut RawContainer)
            .map(|container| FlowArchive(FlowContainer::received(container)))
            .ok_or_else(|| Fault::violated("an opened container is allocated"))
    }

    fn configuration(&self, database: &FlowDatabase) -> Operation<Configuration> {
        started(unsafe { crustacean_file_configuration(database.raw()) })
            .map_ok(|packed| Configuration {
                workers: match packed % 2 {
                    0 => Workers::Disabled,
                    _ => Workers::Enabled,
                },
                encryption: match packed / 2 {
                    0 => Encryption::Off,
                    1 => Encryption::ClusterAware,
                    _ => Encryption::DomainAware,
                },
            })
            .boxed_local()
    }

    fn enable_workers(&self, database: &FlowDatabase) -> Operation<()> {
        finished(unsafe { crustacean_file_enable_workers(database.raw()) })
    }

    fn tenants(&self, database: &FlowDatabase) -> Operation<FlowTenants> {
        started(unsafe { crustacean_file_tenants(database.raw()) })
            .map_ok(|tenants| FlowTenants(tenants as *mut RawTenants))
            .boxed_local()
    }

    fn sealer(
        &self,
        database: &FlowDatabase,
        encryption: Encryption,
        tenants: Option<&FlowTenants>,
        file: &FlowLogFile,
        block_bytes: i64,
    ) -> FlowSealer {
        let tenants = tenants.map_or(std::ptr::null(), |tenants| tenants.0.cast_const());
        FlowSealer(unsafe {
            crustacean_file_sealer_open(
                database.raw(),
                encryption.into(),
                tenants,
                file.raw().cast_const().cast(),
                block_bytes,
            )
        })
    }
}
