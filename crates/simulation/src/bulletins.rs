use std::{ffi::c_void, ptr::NonNull};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_exported::exported;
use crustacean_runtime::host::Operation;
use crustacean_shard_teams::{
    bulletins::{
        Acquaintance, Counter, Directory, Enrolment, Gate, Inquiry, Obituary, Refuge, Registrar,
        Roll, Rolls, Siren, follow_directory, keep_gate, keep_teams_healthy, mourn, serve_teams,
        update_replicas, watch_zone,
    },
    fitness::Ban,
    tracker::Answer,
};
use futures::TryFutureExt;

use crate::{
    database::{FlowDatabase, RawDatabase},
    flow::{RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Collector, Copied, Items, Span, collected, written},
};

type Context = *mut c_void;

#[repr(C)]
pub struct RawGate {
    context: Context,
    distributor: [u64; 2],
    primary: Answer,
    release: extern "C-unwind" fn(Context),
    changed: extern "C-unwind" fn(Context) -> *mut RawOperation,
    open: extern "C-unwind" fn(Context) -> Rolls,
    enrolment: extern "C-unwind" fn(Context, Roll, usize) -> Enrolment,
    ban: extern "C-unwind" fn(Context, Roll, usize, Ban),
    recruit_again: extern "C-unwind" fn(Context),
}

impl Drop for RawGate {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowGate {
    host: FlowHost,
    raw: RawGate,
}

impl From<RawGate> for FlowGate {
    fn from(raw: RawGate) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Gate for FlowGate {
    type Host = FlowHost;

    fn primary(&self) -> Answer {
        self.raw.primary
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn changed(&self) -> Operation<()> {
        finished((self.raw.changed)(self.raw.context))
    }

    fn open(&self) -> Rolls {
        (self.raw.open)(self.raw.context)
    }

    fn enrolment(&self, roll: Roll, place: usize) -> Enrolment {
        (self.raw.enrolment)(self.raw.context, roll, place)
    }

    fn ban(&self, roll: Roll, place: usize, ban: Ban) {
        (self.raw.ban)(self.raw.context, roll, place, ban);
    }

    fn recruit_again(&self) {
        (self.raw.recruit_again)(self.raw.context);
    }
}

#[repr(C)]
pub struct RawRefuge {
    context: Context,
    distributor: [u64; 2],
    database: NonNull<RawDatabase>,
    versions_per_second: f64,
    release: extern "C-unwind" fn(Context),
    sheltered_zone: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    shelter: extern "C-unwind" fn(Context, Items<u8>),
    end_shelter: extern "C-unwind" fn(Context),
}

impl Drop for RawRefuge {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowRefuge {
    host: FlowHost,
    raw: RawRefuge,
}

impl From<RawRefuge> for FlowRefuge {
    fn from(raw: RawRefuge) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Refuge for FlowRefuge {
    type Host = FlowHost;
    type Database = FlowDatabase;

    fn database(&self) -> FlowDatabase {
        unsafe { FlowDatabase::retained(self.raw.database) }
    }

    fn shelter(&self, zone: &[u8]) {
        (self.raw.shelter)(self.raw.context, zone.into());
    }

    fn versions_per_second(&self) -> f64 {
        self.raw.versions_per_second
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn sheltered_zone(&self) -> Option<Bytes> {
        collected::<_, Copied>(|text| (self.raw.sheltered_zone)(self.raw.context, text))
            .into_iter()
            .next()
            .map(|text| text.0)
    }

    fn end_shelter(&self) {
        (self.raw.end_shelter)(self.raw.context);
    }
}

#[repr(C)]
pub struct RawRegistrar {
    context: Context,
    distributor: [u64; 2],
    primary: Answer,
    release: extern "C-unwind" fn(Context),
    datacenter: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    replicas: extern "C-unwind" fn(Context) -> i32,
    prepared: extern "C-unwind" fn(Context) -> *mut RawOperation,
    calm: extern "C-unwind" fn(Context) -> *mut RawOperation,
    update: extern "C-unwind" fn(Context, i32) -> *mut RawOperation,
}

impl Drop for RawRegistrar {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowRegistrar {
    host: FlowHost,
    raw: RawRegistrar,
}

impl From<RawRegistrar> for FlowRegistrar {
    fn from(raw: RawRegistrar) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Registrar for FlowRegistrar {
    type Host = FlowHost;

    fn primary(&self) -> Answer {
        self.raw.primary
    }

    fn update(&self, replicas: i32) -> Operation<i32> {
        let last = started((self.raw.update)(self.raw.context, replicas));
        Box::pin(last.map_ok(|last| last as i32))
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn datacenter(&self) -> Option<Bytes> {
        collected::<_, Copied>(|text| (self.raw.datacenter)(self.raw.context, text))
            .into_iter()
            .next()
            .map(|text| text.0)
    }

    fn replicas(&self) -> i32 {
        (self.raw.replicas)(self.raw.context)
    }

    fn prepared(&self) -> Operation<()> {
        finished((self.raw.prepared)(self.raw.context))
    }

    fn calm(&self) -> Operation<()> {
        finished((self.raw.calm)(self.raw.context))
    }
}

#[repr(C)]
pub struct RawDirectory {
    context: Context,
    distributor: [u64; 2],
    interval: f64,
    release: extern "C-unwind" fn(Context),
    fetch: extern "C-unwind" fn(Context) -> *mut RawOperation,
    removed: extern "C-unwind" fn(Context) -> *mut RawOperation,
    servers: extern "C-unwind" fn(Context) -> usize,
    acquaintance: extern "C-unwind" fn(Context, usize) -> Acquaintance,
    announce_change: extern "C-unwind" fn(Context, usize),
    admit: extern "C-unwind" fn(Context, usize),
    close: extern "C-unwind" fn(Context),
}

impl Drop for RawDirectory {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowDirectory {
    host: FlowHost,
    raw: RawDirectory,
}

impl From<RawDirectory> for FlowDirectory {
    fn from(raw: RawDirectory) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Directory for FlowDirectory {
    type Host = FlowHost;

    fn interval(&self) -> f64 {
        self.raw.interval
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn fetch(&self) -> Operation<()> {
        finished((self.raw.fetch)(self.raw.context))
    }

    fn removed(&self) -> Operation<()> {
        finished((self.raw.removed)(self.raw.context))
    }

    fn servers(&self) -> usize {
        (self.raw.servers)(self.raw.context)
    }

    fn acquaintance(&self, place: usize) -> Acquaintance {
        (self.raw.acquaintance)(self.raw.context, place)
    }

    fn announce_change(&self, place: usize) {
        (self.raw.announce_change)(self.raw.context, place);
    }

    fn admit(&self, place: usize) {
        (self.raw.admit)(self.raw.context, place);
    }

    fn close(&self) {
        (self.raw.close)(self.raw.context);
    }
}

#[repr(C)]
pub struct RawObituary {
    context: Context,
    distributor: [u64; 2],
    delay: f64,
    release: extern "C-unwind" fn(Context),
    identity: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    description: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    shards: extern "C-unwind" fn(Context, Collector<Span>),
    measure: extern "C-unwind" fn(Context, Span) -> *mut RawOperation,
}

impl Drop for RawObituary {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowObituary {
    host: FlowHost,
    raw: RawObituary,
}

impl From<RawObituary> for FlowObituary {
    fn from(raw: RawObituary) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Obituary for FlowObituary {
    type Host = FlowHost;

    fn delay(&self) -> f64 {
        self.raw.delay
    }

    fn shards(&self) -> Vec<KeyRange> {
        collected(|shards| (self.raw.shards)(self.raw.context, shards))
    }

    fn measure(&self, shard: &KeyRange) -> Operation<i64> {
        let bytes = started((self.raw.measure)(self.raw.context, shard.into()));
        Box::pin(bytes.map_ok(|bytes| bytes as i64))
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn identity(&self) -> String {
        written(|text| (self.raw.identity)(self.raw.context, text))
    }

    fn description(&self) -> String {
        written(|text| (self.raw.description)(self.raw.context, text))
    }
}

#[repr(C)]
pub struct RawSiren {
    context: Context,
    distributor: [u64; 2],
    patience: f64,
    release: extern "C-unwind" fn(Context),
    lacks_healthy_teams: extern "C-unwind" fn(Context) -> Answer,
    changed: extern "C-unwind" fn(Context) -> *mut RawOperation,
    build: extern "C-unwind" fn(Context) -> *mut RawOperation,
}

impl Drop for RawSiren {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowSiren {
    host: FlowHost,
    raw: RawSiren,
}

impl From<RawSiren> for FlowSiren {
    fn from(raw: RawSiren) -> Self {
        Self {
            host: FlowHost {
                id: raw.distributor,
            },
            raw,
        }
    }
}

impl Siren for FlowSiren {
    type Host = FlowHost;

    fn patience(&self) -> f64 {
        self.raw.patience
    }

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn lacks_healthy_teams(&self) -> Answer {
        (self.raw.lacks_healthy_teams)(self.raw.context)
    }

    fn changed(&self) -> Operation<()> {
        finished((self.raw.changed)(self.raw.context))
    }

    fn build(&self) -> Operation<()> {
        finished((self.raw.build)(self.raw.context))
    }
}

#[repr(C)]
pub struct RawCounter {
    context: Context,
    release: extern "C-unwind" fn(Context),
    next: extern "C-unwind" fn(Context) -> *mut RawOperation,
    inquiry: extern "C-unwind" fn(Context) -> Inquiry,
    answer_by_servers: extern "C-unwind" fn(Context),
    seek: extern "C-unwind" fn(Context),
}

impl Drop for RawCounter {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowCounter {
    raw: RawCounter,
}

impl From<RawCounter> for FlowCounter {
    fn from(raw: RawCounter) -> Self {
        Self { raw }
    }
}

impl Counter for FlowCounter {
    fn next(&self) -> Operation<()> {
        finished((self.raw.next)(self.raw.context))
    }

    fn inquiry(&self) -> Inquiry {
        (self.raw.inquiry)(self.raw.context)
    }

    fn answer_by_servers(&self) {
        (self.raw.answer_by_servers)(self.raw.context);
    }

    fn seek(&self) {
        (self.raw.seek)(self.raw.context);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_bulletin_keep_gate(
    raw: RawGate,
    completion: RawCompletion,
) -> u64 {
    completion.run(keep_gate(FlowGate::from(raw)))
}

#[exported]
pub extern "C-unwind" fn crustacean_bulletin_watch_zone(
    raw: RawRefuge,
    completion: RawCompletion,
) -> u64 {
    completion.run(watch_zone(FlowRefuge::from(raw)))
}

#[exported]
pub extern "C-unwind" fn crustacean_bulletin_update_replicas(
    raw: RawRegistrar,
    completion: RawCompletion,
) -> u64 {
    completion.run(update_replicas(FlowRegistrar::from(raw)))
}

#[exported]
pub extern "C-unwind" fn crustacean_bulletin_follow_directory(
    raw: RawDirectory,
    completion: RawCompletion,
) -> u64 {
    completion.run(follow_directory(FlowDirectory::from(raw)))
}

#[exported]
pub extern "C-unwind" fn crustacean_bulletin_mourn(
    raw: RawObituary,
    completion: RawCompletion,
) -> u64 {
    completion.run(mourn(FlowObituary::from(raw)))
}

#[exported]
pub extern "C-unwind" fn crustacean_bulletin_keep_teams_healthy(
    raw: RawSiren,
    completion: RawCompletion,
) -> u64 {
    completion.run(keep_teams_healthy(FlowSiren::from(raw)))
}

#[exported]
pub extern "C-unwind" fn crustacean_bulletin_serve_teams(
    raw: RawCounter,
    completion: RawCompletion,
) -> u64 {
    completion.run(serve_teams(FlowCounter::from(raw)))
}
