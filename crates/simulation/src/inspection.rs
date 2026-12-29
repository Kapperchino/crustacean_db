use std::{
    ffi::{CStr, c_char, c_void},
    ptr::NonNull,
};

use bytes::Bytes;
use crustacean_backup::database::Row;
use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_inspection::{
    blueprint::{self, Blueprint, Demand, Exempt, Posture, Scale},
    layers::{Librarian, Presentation, layers},
    notebook::Notebook,
    probes::{Prober, latency},
    settings::{
        self, Regions, Urgency, consistency_check, consistency_scan, previous_coordinators,
        primary_datacenter, version_epoch,
    },
    streams::shared_streams,
};
use crustacean_runtime::{codec::Coded, fault::Fault, host::Hosted};
use crustacean_status::{
    json::Object,
    layers::{Horizon, Tree, Value},
    settings::Redundancy,
};
use futures::TryFutureExt;

use crate::{
    database::{FlowTransaction, RawDatabase, RawTransaction},
    flow::{Delivery, Outcome, RawCompletion},
    host::FlowHost,
    management::{Text, database},
    memory::{Collector, Items, collected},
    status::Section,
};

type RawMessages = c_void;
type RawReasons = c_void;
type RawResult = c_void;
type RawBlueprint = c_void;

#[derive(Clone, Copy)]
#[repr(C)]
pub struct RawNotebook {
    messages: *mut RawMessages,
    reasons: *mut RawReasons,
    available: *mut bool,
    regions: *mut i32,
}

#[repr(C)]
struct RawSetting {
    key: Items<u8>,
    value: Items<u8>,
}

#[repr(C)]
pub struct RawOptional {
    present: i32,
    value: Items<u8>,
}

impl From<&Option<Bytes>> for RawOptional {
    fn from(value: &Option<Bytes>) -> Self {
        Self {
            present: value.is_some().into(),
            value: value.as_deref().unwrap_or_default().into(),
        }
    }
}

#[derive(Default)]
#[repr(C)]
struct RawDemand {
    team: i32,
    usable_regions: i32,
}

#[repr(C)]
struct RawPosture {
    replication: i32,
    distribution: i32,
    zone: RawOptional,
    seconds: i64,
    unbalanced: RawOptional,
}

unsafe extern "C-unwind" {
    fn crustacean_inspection_note(
        messages: *mut RawMessages,
        name: Items<u8>,
        description: Items<u8>,
    );
    fn crustacean_inspection_lack(reasons: *mut RawReasons, reason: Items<u8>);
    fn crustacean_inspection_explain(code: i32) -> *const c_char;
    fn crustacean_inspection_document(section: Items<u8>) -> *mut RawResult;
    fn crustacean_inspection_value(value: RawOptional) -> *mut RawResult;
    fn crustacean_inspection_wiggles(primary: RawOptional, remote: RawOptional) -> *mut RawResult;
    fn crustacean_inspection_stopwatch() -> f64;
    fn crustacean_inspection_adopt_version(
        source: *mut RawTransaction,
        target: *mut RawTransaction,
    );
    fn crustacean_inspection_conflict(transaction: *mut RawTransaction);
    fn crustacean_inspection_limit(transaction: *mut RawTransaction, milliseconds: i64) -> Outcome;
    fn crustacean_inspection_horizon() -> u64;
    fn crustacean_inspection_set_horizon(version: i64);
    fn crustacean_inspection_parse(text: Items<u8>, tree: Collector<Items<u8>>);
    fn crustacean_inspection_present(tree: Items<u8>, length: *mut i32) -> *mut RawResult;
    fn crustacean_inspection_blueprint_open() -> *mut RawBlueprint;
    fn crustacean_inspection_blueprint_drop(blueprint: *mut RawBlueprint);
    fn crustacean_inspection_blueprint_adopt(
        blueprint: *mut RawBlueprint,
        rows: Items<RawSetting>,
        demand: *mut RawDemand,
        datacenters: Collector<Items<u8>>,
    );
    fn crustacean_inspection_blueprint_adopt_nothing(
        blueprint: *mut RawBlueprint,
        demand: *mut RawDemand,
        datacenters: Collector<Items<u8>>,
    );
    fn crustacean_inspection_blueprint_conclude(blueprint: *mut RawBlueprint, posture: RawPosture);
}

#[derive(Clone)]
pub struct FlowNotebook {
    host: FlowHost,
    raw: RawNotebook,
}

impl From<RawNotebook> for FlowNotebook {
    fn from(raw: RawNotebook) -> Self {
        Self {
            host: FlowHost { id: [0; 2] },
            raw,
        }
    }
}

impl Hosted for FlowNotebook {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }
}

impl Notebook for FlowNotebook {
    fn note(&self, name: &str, description: &str) {
        let [name, description] = [name, description].map(|text| Items::from(text.as_bytes()));
        unsafe { crustacean_inspection_note(self.raw.messages, name, description) };
    }

    fn lacks(&self, reason: &str) {
        unsafe { crustacean_inspection_lack(self.raw.reasons, reason.as_bytes().into()) };
    }

    fn explain(&self, fault: &Fault) -> String {
        let text = unsafe { CStr::from_ptr(crustacean_inspection_explain(fault.code.0)) };
        text.to_string_lossy().into_owned()
    }
}

impl Regions for FlowNotebook {
    fn count_replicated(&self, regions: usize) {
        unsafe { self.raw.regions.write(regions as i32) };
    }
}

impl Prober for FlowNotebook {
    type Transaction = FlowTransaction;

    fn stopwatch(&self) -> f64 {
        unsafe { crustacean_inspection_stopwatch() }
    }

    fn adopt_version(&self, source: &FlowTransaction, target: &FlowTransaction) {
        unsafe { crustacean_inspection_adopt_version(source.raw(), target.raw()) };
    }

    fn conflict_with_itself(&self, transaction: &FlowTransaction) {
        unsafe { crustacean_inspection_conflict(transaction.raw()) };
    }

    fn call_unavailable(&self) {
        unsafe { self.raw.available.write(false) };
    }
}

pub struct FlowResult(pub *mut RawResult);

impl Delivery for FlowResult {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        self.0 as u64
    }
}

impl Librarian for FlowNotebook {
    type Transaction = FlowTransaction;
    type Report = FlowResult;

    fn limit(&self, transaction: &FlowTransaction, milliseconds: i64) -> Result<(), Fault> {
        unsafe { crustacean_inspection_limit(transaction.raw(), milliseconds) }.finished()
    }

    fn horizon(&self) -> Horizon {
        Horizon(unsafe { crustacean_inspection_horizon() })
    }

    fn set_horizon(&self, version: Version) {
        unsafe { crustacean_inspection_set_horizon(version.0) };
    }

    fn parse(&self, text: &[u8]) -> Option<Tree> {
        let read = |tree| unsafe { crustacean_inspection_parse(text.into(), tree) };
        let trees: Vec<Text> = collected(read);
        trees
            .into_iter()
            .next()
            .and_then(|Text(tree)| Value::decoded(tree).ok())
            .and_then(Value::into_tree)
    }

    fn present(&self, tree: Tree) -> Presentation<FlowResult> {
        let tree = Value::Tree(tree).encoded();
        let mut length = 0;
        let report =
            unsafe { crustacean_inspection_present(tree.as_slice().into(), &raw mut length) };
        Presentation {
            report: FlowResult(report),
            length,
        }
    }
}

pub fn document(object: Object) -> FlowResult {
    let section = Section::from(object.body()).encoded();
    FlowResult(unsafe { crustacean_inspection_document(section.as_slice().into()) })
}

fn value(value: Option<Bytes>) -> FlowResult {
    FlowResult(unsafe { crustacean_inspection_value((&value).into()) })
}

struct FlowBlueprint(NonNull<RawBlueprint>);

impl FlowBlueprint {
    fn open() -> Self {
        let opened = NonNull::new(unsafe { crustacean_inspection_blueprint_open() });
        Self(opened.expect("a blueprint can be opened"))
    }

    fn demanded(
        &self,
        ask: impl FnOnce(*mut RawBlueprint, *mut RawDemand, Collector<Items<u8>>),
    ) -> Demand {
        let mut demand = RawDemand::default();
        let datacenters: Vec<Text> =
            collected(|datacenters| ask(self.0.as_ptr(), &raw mut demand, datacenters));
        Demand {
            redundancy: Redundancy {
                team: demand.team,
                usable_regions: demand.usable_regions,
            },
            datacenters: datacenters.into_iter().map(|Text(id)| id).collect(),
        }
    }
}

impl Drop for FlowBlueprint {
    fn drop(&mut self) {
        unsafe { crustacean_inspection_blueprint_drop(self.0.as_ptr()) };
    }
}

impl Delivery for FlowBlueprint {
    fn deliver(self, _completion: &RawCompletion) -> u64 {
        std::mem::ManuallyDrop::new(self).0.as_ptr() as u64
    }
}

impl Blueprint for FlowBlueprint {
    fn adopt(&self, rows: &[Row]) -> Demand {
        let rows: Vec<_> = rows
            .iter()
            .map(|Row { key, value }| RawSetting {
                key: key[..].into(),
                value: value[..].into(),
            })
            .collect();
        self.demanded(|blueprint, demand, datacenters| unsafe {
            crustacean_inspection_blueprint_adopt(
                blueprint,
                rows.as_slice().into(),
                demand,
                datacenters,
            );
        })
    }

    fn adopt_nothing(&self) -> Demand {
        self.demanded(|blueprint, demand, datacenters| unsafe {
            crustacean_inspection_blueprint_adopt_nothing(blueprint, demand, datacenters);
        })
    }

    fn conclude(&self, posture: Posture) {
        let Posture {
            replication,
            exempt,
            unbalanced,
            distribution,
        } = posture;
        let seconds = exempt.as_ref().map_or(0, |exempt| exempt.seconds);
        let zone = exempt.map(|Exempt { zone, .. }| zone);
        let posture = RawPosture {
            replication: replication as i32,
            distribution: distribution as i32,
            zone: (&zone).into(),
            seconds,
            unbalanced: (&unbalanced).into(),
        };
        unsafe { crustacean_inspection_blueprint_conclude(self.0.as_ptr(), posture) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_version_epoch(
    raw: *mut RawDatabase,
    notebook: RawNotebook,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { database(raw) };
    let epoch = version_epoch(FlowNotebook::from(notebook), database);
    completion.run(epoch.map_ok(document))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_consistency_check(
    raw: *mut RawDatabase,
    notebook: RawNotebook,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { database(raw) };
    completion.run(consistency_check(FlowNotebook::from(notebook), database))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_streams(
    raw: *mut RawDatabase,
    notebook: RawNotebook,
    rows: usize,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { database(raw) };
    completion.run(shared_streams(FlowNotebook::from(notebook), database, rows))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_configuration(
    raw: *mut RawDatabase,
    notebook: RawNotebook,
    rows: usize,
    versions_per_second: i64,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { database(raw) };
    let scale = Scale {
        rows,
        versions_per_second,
    };
    completion.run(async move {
        let blueprint = FlowBlueprint::open();
        blueprint::load(&FlowNotebook::from(notebook), database, &blueprint, scale).await?;
        Ok(blueprint)
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_lock(
    raw: *mut RawDatabase,
    notebook: RawNotebook,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { database(raw) };
    let lock = settings::lock(FlowNotebook::from(notebook), database);
    completion.run(lock.map_ok(document))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_primary_datacenter(
    raw: *mut RawDatabase,
    notebook: RawNotebook,
    rows: usize,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { database(raw) };
    let primary = primary_datacenter(FlowNotebook::from(notebook), database, rows);
    completion.run(primary.map_ok(value))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_previous_coordinators(
    raw: *mut RawDatabase,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { database(raw) };
    completion.run(previous_coordinators(database).map_ok(value))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_consistency_scan(
    raw: *mut RawDatabase,
    notebook: RawNotebook,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { database(raw) };
    let scan = consistency_scan(FlowNotebook::from(notebook), database);
    completion.run(scan.map_ok(value))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_wiggles(
    raw: *mut RawDatabase,
    primary: Items<u8>,
    remote: Items<u8>,
    urgency: Urgency,
    completion: RawCompletion,
) -> u64 {
    let (database, keys) = unsafe { (database(raw), [primary.to_bytes(), remote.to_bytes()]) };
    let wiggles = settings::wiggles(database, keys, urgency);
    completion.run(wiggles.map_ok(|wiggles| {
        let [primary, remote] = [&wiggles.primary, &wiggles.remote].map(RawOptional::from);
        FlowResult(unsafe { crustacean_inspection_wiggles(primary, remote) })
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_latency(
    raw: *mut RawDatabase,
    notebook: RawNotebook,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { database(raw) };
    let latency = latency(FlowNotebook::from(notebook), database);
    completion.run(latency.map_ok(document))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_inspect_layers(
    raw: *mut RawDatabase,
    notebook: RawNotebook,
    completion: RawCompletion,
) -> u64 {
    let database = unsafe { database(raw) };
    completion.run(layers(FlowNotebook::from(notebook), database))
}
