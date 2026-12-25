use std::{ffi::c_void, ptr::NonNull, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    restore::{
        asset::Rebasing,
        controller::{
            Appointment, Brief, Controller, Ending, Fleet, Inventory, Knobs, Load, Recruit,
        },
        loader::Cargo,
        plan::{BackupFile, Contents},
        ranges::RangeVersions,
        role::{Novelty, Surroundings, Title, Usage},
        routes::Routes,
        samples::Sample,
    },
    uid::Uid,
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::FlowDatabase,
    flow::{Outcome, RawCompletion, RawOperation, fetched, finished, started},
    host::FlowHost,
    memory::{Items, Span},
    restore::{FlowCounters, FlowSurroundings, RawAsset, RawRangeVersion, RawRoute, RawSample},
};

type FlowController = Rc<Controller<FlowFleet>>;
type RawFleet = c_void;
type RawOrder = c_void;
type RawInventory = c_void;

#[repr(C)]
struct RawBrief {
    id: Uid,
    target: i64,
    range: Span,
    url: Items<u8>,
    added: Items<u8>,
    removed: Items<u8>,
    description: Items<u8>,
}

#[repr(C)]
struct RawBackupFile {
    name: Items<u8>,
    version: i64,
    begin: i64,
    end: i64,
    block_bytes: i64,
    bytes: i64,
    index: i32,
    partition: i32,
    contents: Contents,
}

impl From<&BackupFile> for RawBackupFile {
    fn from(file: &BackupFile) -> Self {
        Self {
            name: file.name.as_bytes().into(),
            version: file.version.0,
            begin: file.begin.0,
            end: file.end.0,
            block_bytes: file.block_bytes,
            bytes: file.bytes,
            index: file.index,
            partition: file.partition,
            contents: file.contents,
        }
    }
}

impl RawBackupFile {
    unsafe fn to_file(&self) -> BackupFile {
        BackupFile {
            contents: self.contents,
            name: String::from_utf8_lossy(unsafe { self.name.as_slice() }).into_owned(),
            version: Version(self.version),
            begin: Version(self.begin),
            end: Version(self.end),
            block_bytes: self.block_bytes,
            bytes: self.bytes,
            index: self.index,
            partition: self.partition,
        }
    }
}

#[repr(C)]
struct RawInventoryView {
    files: Items<RawBackupFile>,
    target: i64,
    description: Items<u8>,
}

#[repr(C)]
struct RawAppointment {
    worker: Uid,
    title: Title,
    position: i32,
}

#[repr(C)]
struct RawLoad {
    loader: Uid,
    asset: RawAsset,
    file: RawBackupFile,
}

unsafe extern "C-unwind" {
    fn crustacean_fleet_retain(fleet: *mut RawFleet);
    fn crustacean_fleet_release(fleet: *mut RawFleet);
    fn crustacean_order_read(stored: Items<u8>) -> Outcome;
    fn crustacean_order_brief(order: *mut RawOrder) -> RawBrief;
    fn crustacean_order_drop(order: *mut RawOrder);
    fn crustacean_inventory_view(inventory: *mut RawInventory) -> RawInventoryView;
    fn crustacean_inventory_release(inventory: *mut RawInventory);
    fn crustacean_fleet_recruit(
        fleet: *mut RawFleet,
        appointments: Items<RawAppointment>,
    ) -> *mut RawOperation;
    fn crustacean_fleet_take_inventory(
        fleet: *mut RawFleet,
        order: *mut RawOrder,
    ) -> *mut RawOperation;
    fn crustacean_fleet_rows_range(fleet: *mut RawFleet, file: RawBackupFile) -> *mut RawOperation;
    fn crustacean_fleet_share_ranges(
        fleet: *mut RawFleet,
        ranges: Items<RawRangeVersion>,
    ) -> *mut RawOperation;
    fn crustacean_fleet_prepare(
        fleet: *mut RawFleet,
        title: Title,
        batch: i32,
    ) -> *mut RawOperation;
    fn crustacean_fleet_load(
        fleet: *mut RawFleet,
        order: *mut RawOrder,
        batch: i32,
        loads: Items<RawLoad>,
    ) -> *mut RawOperation;
    fn crustacean_fleet_send(
        fleet: *mut RawFleet,
        batch: i32,
        cargo: i32,
        routes: Items<RawRoute>,
    ) -> *mut RawOperation;
    fn crustacean_fleet_apply(fleet: *mut RawFleet, batch: i32) -> *mut RawOperation;
    fn crustacean_fleet_adjust_rates(
        fleet: *mut RawFleet,
        batch: i32,
        megabytes: Items<f64>,
    ) -> *mut RawOperation;
    fn crustacean_fleet_conclude(fleet: *mut RawFleet, batch: i32) -> *mut RawOperation;
    fn crustacean_fleet_finish(
        fleet: *mut RawFleet,
        title: Title,
        ending: Ending,
    ) -> *mut RawOperation;
}

fn words(answer: &[u8]) -> impl Iterator<Item = u64> {
    let (words, _) = answer.as_chunks();
    words.iter().map(|word| u64::from_ne_bytes(*word))
}

fn novelties(operation: *mut RawOperation) -> Operation<Vec<Novelty>> {
    fetched(operation)
        .map_ok(|answers| {
            words(&answers)
                .map(|answer| [Novelty::New, Novelty::Repeated][answer as usize])
                .collect()
        })
        .boxed_local()
}

struct Retained(NonNull<RawFleet>);

impl Retained {
    unsafe fn by(fleet: NonNull<RawFleet>) -> Self {
        unsafe { crustacean_fleet_retain(fleet.as_ptr()) };
        Self(fleet)
    }
}

impl Drop for Retained {
    fn drop(&mut self) {
        unsafe { crustacean_fleet_release(self.0.as_ptr()) };
    }
}

struct Decoded(*mut RawOrder);

impl Drop for Decoded {
    fn drop(&mut self) {
        unsafe { crustacean_order_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowOrder(Rc<Decoded>);

struct Listed(*mut RawInventory);

impl Drop for Listed {
    fn drop(&mut self) {
        unsafe { crustacean_inventory_release(self.0) };
    }
}

impl From<Listed> for Inventory {
    fn from(listed: Listed) -> Self {
        let view = unsafe { crustacean_inventory_view(listed.0) };
        let files = unsafe { view.files.as_slice() };
        Self {
            target: Version(view.target),
            description: unsafe { view.description.to_bytes() },
            files: files.iter().map(|file| unsafe { file.to_file() }).collect(),
        }
    }
}

#[derive(Clone)]
pub struct FlowFleet {
    surroundings: FlowSurroundings,
    fleet: Rc<Retained>,
    workers: Rc<[Uid]>,
}

impl FlowFleet {
    fn raw(&self) -> *mut RawFleet {
        self.fleet.0.as_ptr()
    }
}

impl Surroundings for FlowFleet {
    type Host = FlowHost;
    type Database = FlowDatabase;
    type Counters = FlowCounters;

    fn host(&self) -> &FlowHost {
        self.surroundings.host()
    }

    fn database(&self) -> &FlowDatabase {
        self.surroundings.database()
    }

    fn counters(&self, batch: i32) -> FlowCounters {
        self.surroundings.counters(batch)
    }

    fn usage(&self) -> Option<Usage> {
        self.surroundings.usage()
    }

    fn process_memory(&self) -> i64 {
        self.surroundings.process_memory()
    }

    fn unique_id(&self) -> Uid {
        self.surroundings.unique_id()
    }
}

impl Fleet for FlowFleet {
    type Order = FlowOrder;

    fn workers(&self) -> &[Uid] {
        &self.workers
    }

    fn recruit(&self, appointments: Vec<Appointment>) -> Operation<Vec<Recruit>> {
        let raw: Vec<RawAppointment> = appointments
            .iter()
            .map(|appointment| RawAppointment {
                worker: appointment.worker,
                title: appointment.title,
                position: appointment.position,
            })
            .collect();
        let recruited =
            fetched(unsafe { crustacean_fleet_recruit(self.raw(), raw.as_slice().into()) });
        async move {
            let answers: Vec<u64> = words(&recruited.await?).collect();
            let (recruits, _) = answers.as_chunks();
            let recruits = recruits.iter().map(|[title, first, second]| Recruit {
                title: [Title::Loader, Title::Applier][*title as usize],
                id: Uid([*first, *second]),
            });
            Ok(recruits.collect())
        }
        .boxed_local()
    }

    fn read_order(&self, stored: &Bytes) -> Result<FlowOrder, Fault> {
        unsafe { crustacean_order_read(stored.as_ref().into()) }
            .result()
            .map(|order| FlowOrder(Rc::new(Decoded(order as *mut RawOrder))))
    }

    fn describe(&self, order: &FlowOrder) -> String {
        let description = unsafe {
            crustacean_order_brief(order.0.0)
                .description
                .as_slice()
                .to_vec()
        };
        String::from_utf8_lossy(&description).into_owned()
    }

    fn brief(&self, order: &FlowOrder) -> Result<Brief, Fault> {
        unsafe {
            let raw = crustacean_order_brief(order.0.0);
            Ok(Brief {
                id: raw.id,
                target: Version(raw.target),
                url: raw.url.to_bytes(),
                range: raw.range.to_range(),
                rebasing: Rebasing::new(raw.added.to_bytes(), raw.removed.as_slice())?,
            })
        }
    }

    fn take_inventory(&self, order: &FlowOrder) -> Operation<Inventory> {
        started(unsafe { crustacean_fleet_take_inventory(self.raw(), order.0.0) })
            .map_ok(|inventory| Listed(inventory as *mut RawInventory).into())
            .boxed_local()
    }

    fn rows_range(&self, _order: &FlowOrder, file: &BackupFile) -> Operation<KeyRange> {
        let range = fetched(unsafe { crustacean_fleet_rows_range(self.raw(), file.into()) });
        async move {
            let answer = Bytes::from(range.await?);
            let begin_bytes = words(&answer).next().map_or(0, |length| length as usize);
            let keys = answer.slice(size_of::<u64>()..);
            let (begin, end) = (keys.slice(..begin_bytes), keys.slice(begin_bytes..));
            Ok(KeyRange::new(begin, end).expect("the keys of a file are in order"))
        }
        .boxed_local()
    }

    fn share_ranges(&self, ranges: &RangeVersions) -> Operation<()> {
        let entries: Vec<(KeyRange, Version)> = ranges.entries().collect();
        let raw: Vec<RawRangeVersion> = entries
            .iter()
            .map(|(range, version)| RawRangeVersion {
                range: range.into(),
                version: version.0,
            })
            .collect();
        finished(unsafe { crustacean_fleet_share_ranges(self.raw(), raw.as_slice().into()) })
    }

    fn prepare(&self, title: Title, batch: i32) -> Operation<()> {
        finished(unsafe { crustacean_fleet_prepare(self.raw(), title, batch) })
    }

    fn load(&self, order: &FlowOrder, batch: i32, loads: &[Load]) -> Operation<Vec<Novelty>> {
        let raw: Vec<RawLoad> = loads
            .iter()
            .map(|load| RawLoad {
                loader: load.loader,
                asset: (&load.asset).into(),
                file: (&load.file).into(),
            })
            .collect();
        novelties(unsafe {
            crustacean_fleet_load(self.raw(), order.0.0, batch, raw.as_slice().into())
        })
    }

    fn send(&self, batch: i32, cargo: Cargo, routes: &Routes) -> Operation<()> {
        let routes: Vec<RawRoute> = routes
            .bounds()
            .map(|(begin, applier)| RawRoute {
                begin: begin.as_ref().into(),
                applier: *applier,
            })
            .collect();
        finished(unsafe {
            crustacean_fleet_send(self.raw(), batch, cargo as i32, routes.as_slice().into())
        })
    }

    fn apply(&self, batch: i32) -> Operation<Vec<Novelty>> {
        novelties(unsafe { crustacean_fleet_apply(self.raw(), batch) })
    }

    fn adjust_rates(&self, batch: i32, megabytes: &[f64]) -> Operation<Vec<f64>> {
        fetched(unsafe { crustacean_fleet_adjust_rates(self.raw(), batch, megabytes.into()) })
            .map_ok(|answers| words(&answers).map(f64::from_bits).collect())
            .boxed_local()
    }

    fn conclude(&self, batch: i32) -> Operation<()> {
        finished(unsafe { crustacean_fleet_conclude(self.raw(), batch) })
    }

    fn finish(&self, title: Title, ending: Ending) -> Operation<()> {
        finished(unsafe { crustacean_fleet_finish(self.raw(), title, ending) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_controller_new(
    id: Uid,
    database: NonNull<c_void>,
    fleet: NonNull<c_void>,
    workers: Items<Uid>,
    knobs: Knobs,
) -> *mut FlowController {
    let fleet = FlowFleet {
        surroundings: FlowSurroundings {
            title: Title::Controller,
            id,
            host: FlowHost { id: id.0 },
            database: unsafe { FlowDatabase::retained(database) },
        },
        fleet: Rc::new(unsafe { Retained::by(fleet) }),
        workers: unsafe { workers.as_slice() }.into(),
    };
    Box::into_raw(Box::new(Rc::new(Controller::new(fleet, id, knobs))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_controller_drop(controller: *mut FlowController) {
    drop(unsafe { Box::from_raw(controller) });
}

#[exported]
pub extern "C-unwind" fn crustacean_controller_serve(
    controller: &FlowController,
    completion: RawCompletion,
) -> u64 {
    completion.run(controller.clone().serve())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_controller_sample(
    controller: &FlowController,
    batch: i32,
    message: Uid,
    samples: Items<RawSample>,
) -> Outcome {
    let samples = unsafe { samples.as_slice() }.iter().map(|sample| Sample {
        key: unsafe { sample.key.to_bytes() },
        bytes: sample.bytes,
    });
    controller.sample(batch, message, samples).map(drop).into()
}
