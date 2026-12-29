use std::{ffi::c_void, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    container::spanning::{Blocks, span_of},
    restore::{
        asset::Rebasing,
        controller::{
            Appointment, Brief, Controller, Ending, Fleet, Inventory, Knobs, Load, Recruit,
            SampleLetter,
        },
        duty::Mailbox,
        inventory::{Errand, FileUses, take_inventory},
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
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    container::{FlowCalendar, FlowRanges, FlowShelf, RawShelf},
    database::FlowDatabase,
    flow::{Outcome, RawOperation, started},
    host::FlowHost,
    memory::{Collector, Items, Span, collected},
    restore::{
        FlowBatch, FlowCounters, FlowSurroundings, RawAsset, RawBatch, RawRangeVersion, RawReply,
        RawRoute, RawSample, novelty,
    },
};

pub type FlowController = Controller<FlowFleet>;
pub type RawFleet = c_void;
pub type RawSampleMail = c_void;
type RawOrder = c_void;
type RawRecruited = c_void;
type RawLetter = c_void;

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
struct RawAppointment {
    worker: Uid,
    title: Title,
    position: i32,
}

#[repr(C)]
struct RawLoad {
    loader: Uid,
    asset: RawAsset,
    version: i64,
    block_bytes: i64,
    holds_rows: i32,
}

#[repr(C)]
struct RawSamplesPage {
    batch: i32,
    message: Uid,
    samples: Items<RawSample>,
    reply: RawReply,
}

unsafe extern "C-unwind" {
    fn crustacean_controller_knobs() -> Knobs;
    fn crustacean_versions_per_second() -> i64;
    fn crustacean_fleet_id(fleet: *const RawFleet) -> Uid;
    fn crustacean_fleet_workers(fleet: *const RawFleet, workers: Collector<Uid>);
    fn crustacean_fleet_release(fleet: *mut RawFleet);
    fn crustacean_order_read(stored: Items<u8>) -> Outcome;
    fn crustacean_order_brief(order: *const RawOrder) -> RawBrief;
    fn crustacean_order_drop(order: *mut RawOrder);
    fn crustacean_fleet_container(fleet: *mut RawFleet, order: *const RawOrder) -> Outcome;
    fn crustacean_fleet_recruit(
        fleet: *mut RawFleet,
        appointments: Items<RawAppointment>,
    ) -> *mut RawBatch;
    fn crustacean_fleet_enlist(fleet: *mut RawFleet, recruited: *const RawRecruited) -> Recruit;
    fn crustacean_recruit_drop(recruited: *mut RawRecruited);
    fn crustacean_fleet_share_ranges(
        fleet: *mut RawFleet,
        ranges: Items<RawRangeVersion>,
    ) -> *mut RawBatch;
    fn crustacean_fleet_prepare(fleet: *mut RawFleet, title: Title, batch: i32) -> *mut RawBatch;
    fn crustacean_fleet_load(
        fleet: *mut RawFleet,
        order: *const RawOrder,
        batch: i32,
        loads: Items<RawLoad>,
    ) -> *mut RawBatch;
    fn crustacean_fleet_send(
        fleet: *mut RawFleet,
        batch: i32,
        cargo: i32,
        routes: Items<RawRoute>,
    ) -> *mut RawBatch;
    fn crustacean_fleet_apply(fleet: *mut RawFleet, batch: i32) -> *mut RawBatch;
    fn crustacean_fleet_adjust_rates(
        fleet: *mut RawFleet,
        batch: i32,
        megabytes: Items<f64>,
    ) -> *mut RawBatch;
    fn crustacean_fleet_conclude(fleet: *mut RawFleet, batch: i32) -> *mut RawBatch;
    fn crustacean_fleet_finish(fleet: *mut RawFleet, title: Title, ending: Ending)
    -> *mut RawBatch;
    fn crustacean_samples_next(mail: *const RawSampleMail) -> *mut RawOperation;
    fn crustacean_samples_open(letter: *mut RawLetter) -> RawSamplesPage;
    fn crustacean_samples_letter_drop(letter: *mut RawLetter);
    fn crustacean_samples_drop(mail: *mut RawSampleMail);
}

struct Owned(*mut RawFleet);

impl Drop for Owned {
    fn drop(&mut self) {
        unsafe { crustacean_fleet_release(self.0) };
    }
}

struct RecruitReply(*mut RawRecruited);

impl Drop for RecruitReply {
    fn drop(&mut self) {
        unsafe { crustacean_recruit_drop(self.0) };
    }
}

#[derive(Clone)]
struct Recruited(Rc<RecruitReply>);

impl Recruited {
    fn received(reply: u64) -> Self {
        Self(Rc::new(RecruitReply(reply as *mut RawRecruited)))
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

#[derive(Clone)]
pub struct FlowFleet {
    surroundings: FlowSurroundings,
    fleet: Rc<Owned>,
    workers: Rc<[Uid]>,
    uses: FileUses,
}

impl FlowFleet {
    pub fn commanded(fleet: *mut RawFleet, database: FlowDatabase) -> FlowController {
        let id = unsafe { crustacean_fleet_id(fleet) };
        let workers = collected::<Uid, Uid>(|ids| unsafe { crustacean_fleet_workers(fleet, ids) });
        let knobs = unsafe { crustacean_controller_knobs() };
        let fleet = Self {
            surroundings: FlowSurroundings {
                title: Title::Controller,
                id,
                host: FlowHost { id: id.0 },
                database,
            },
            fleet: Rc::new(Owned(fleet)),
            workers: workers.into(),
            uses: FileUses {
                range_files: knobs.range_files,
                log_files: knobs.log_files,
            },
        };
        Controller::new(fleet, id, knobs)
    }

    fn raw(&self) -> *mut RawFleet {
        self.fleet.0
    }

    fn shelf(&self, order: &FlowOrder) -> Result<FlowShelf, Fault> {
        unsafe { crustacean_fleet_container(self.raw(), order.0.0) }
            .result()
            .map(|shelf| unsafe { FlowShelf::adopted(shelf as *mut RawShelf) })
    }

    fn told(&self, batch: *mut RawBatch) -> Operation<()> {
        FlowBatch::received(batch, novelty).deliver(self.host())
    }

    fn asked(&self, batch: *mut RawBatch) -> Operation<Vec<Novelty>> {
        FlowBatch::received(batch, novelty).answers(self.host())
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
        let batch = unsafe { crustacean_fleet_recruit(self.raw(), raw.as_slice().into()) };
        let recruited = FlowBatch::received(batch, Recruited::received).answers(self.host());
        let fleet = self.clone();
        async move {
            let recruited = recruited.await?;
            let recruits = recruited
                .iter()
                .map(|Recruited(reply)| unsafe { crustacean_fleet_enlist(fleet.raw(), reply.0) });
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
        let (fleet, order) = (self.clone(), order.clone());
        async move {
            let brief = fleet.brief(&order)?;
            let shelf = fleet.shelf(&order)?;
            let calendar = FlowCalendar {
                versions_per_second: unsafe { crustacean_versions_per_second() },
            };
            let errand = Errand {
                target: brief.target,
                uses: fleet.uses,
            };
            take_inventory(&shelf, fleet.database(), &calendar, errand).await
        }
        .boxed_local()
    }

    fn rows_range(&self, order: &FlowOrder, file: &BackupFile) -> Operation<KeyRange> {
        let blocks = Blocks {
            file_bytes: file.bytes,
            block_bytes: file.block_bytes,
        };
        let ranges = self.shelf(order).map(|shelf| FlowRanges {
            shelf,
            database: self.database().clone(),
            path: file.name.clone(),
        });
        Actor::launch(async move { span_of(&ranges?, blocks).await }).boxed_local()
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
        self.told(unsafe { crustacean_fleet_share_ranges(self.raw(), raw.as_slice().into()) })
    }

    fn prepare(&self, title: Title, batch: i32) -> Operation<()> {
        self.told(unsafe { crustacean_fleet_prepare(self.raw(), title, batch) })
    }

    fn load(&self, order: &FlowOrder, batch: i32, loads: &[Load]) -> Operation<Vec<Novelty>> {
        let raw: Vec<RawLoad> = loads
            .iter()
            .map(|load| RawLoad {
                loader: load.loader,
                asset: (&load.asset).into(),
                version: load.file.version.0,
                block_bytes: load.file.block_bytes,
                holds_rows: match load.file.contents {
                    Contents::Rows => 1,
                    Contents::Log => 0,
                },
            })
            .collect();
        self.asked(unsafe {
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
        self.told(unsafe {
            crustacean_fleet_send(self.raw(), batch, cargo as i32, routes.as_slice().into())
        })
    }

    fn apply(&self, batch: i32) -> Operation<Vec<Novelty>> {
        self.asked(unsafe { crustacean_fleet_apply(self.raw(), batch) })
    }

    fn adjust_rates(&self, batch: i32, megabytes: &[f64]) -> Operation<Vec<f64>> {
        let batch = unsafe { crustacean_fleet_adjust_rates(self.raw(), batch, megabytes.into()) };
        FlowBatch::received(batch, f64::from_bits).answers(self.host())
    }

    fn conclude(&self, batch: i32) -> Operation<()> {
        self.told(unsafe { crustacean_fleet_conclude(self.raw(), batch) })
    }

    fn finish(&self, title: Title, ending: Ending) -> Operation<()> {
        self.told(unsafe { crustacean_fleet_finish(self.raw(), title, ending) })
    }
}

struct Letter(*mut RawLetter);

impl Drop for Letter {
    fn drop(&mut self) {
        unsafe { crustacean_samples_letter_drop(self.0) };
    }
}

pub struct FlowSampleMail(*mut RawSampleMail);

impl Drop for FlowSampleMail {
    fn drop(&mut self) {
        unsafe { crustacean_samples_drop(self.0) };
    }
}

impl FlowSampleMail {
    pub fn received(mail: *mut RawSampleMail) -> Self {
        Self(mail)
    }
}

fn opened(letter: u64) -> SampleLetter {
    let letter = Letter(letter as *mut RawLetter);
    let page = unsafe { crustacean_samples_open(letter.0) };
    let samples = unsafe { page.samples.as_slice() }
        .iter()
        .map(|sample| Sample {
            key: unsafe { sample.key.to_bytes() },
            bytes: sample.bytes,
        });
    SampleLetter {
        batch: page.batch,
        message: page.message,
        samples: samples.collect(),
        reply: page.reply.without_details(),
    }
}

impl Mailbox for FlowSampleMail {
    type Letter = SampleLetter;

    fn next(&self) -> Operation<SampleLetter> {
        started(unsafe { crustacean_samples_next(self.0) })
            .map_ok(opened)
            .boxed_local()
    }
}
