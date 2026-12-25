use std::{ffi::c_void, mem::ManuallyDrop};

use crustacean_backup::{
    restore::{
        asset::{Asset, Rebasing},
        role::{Counters, Novelty, Reply, Surroundings, Title, Usage},
    },
    uid::Uid,
};
use crustacean_core::version::Version;
use crustacean_runtime::fault::Fault;

use crate::{
    database::FlowDatabase,
    host::FlowHost,
    memory::{Items, Span},
};

type RawCounters = c_void;

unsafe extern "C-unwind" {
    fn crustacean_restore_counters_new(title: Title, id: Uid, batch: i32) -> *mut RawCounters;
    fn crustacean_restore_counters_add(counters: *mut RawCounters, counter: usize, amount: i64);
    fn crustacean_restore_counters_drop(counters: *mut RawCounters);
    fn crustacean_process_usage(usage: *mut Usage) -> i32;
    fn crustacean_process_memory() -> i64;
    fn crustacean_unique_id() -> Uid;
}

#[repr(C)]
pub struct RawReply {
    context: *mut c_void,
    answer: unsafe extern "C-unwind" fn(*mut c_void, f64),
    abandon: unsafe extern "C-unwind" fn(*mut c_void),
}

impl Drop for RawReply {
    fn drop(&mut self) {
        unsafe { (self.abandon)(self.context) };
    }
}

impl RawReply {
    fn answer(self, value: f64) {
        let reply = ManuallyDrop::new(self);
        unsafe { (reply.answer)(reply.context, value) };
    }

    pub fn with_number(self) -> Reply<f64> {
        Box::new(move |value| self.answer(value))
    }

    pub fn with_novelty(self) -> Reply<Novelty> {
        Box::new(move |novelty| {
            self.answer(match novelty {
                Novelty::New => 0.0,
                Novelty::Repeated => 1.0,
            });
        })
    }
}

#[repr(C)]
pub struct RawAsset {
    id: Uid,
    begin: i64,
    end: i64,
    range: Span,
    name: Items<u8>,
    added: Items<u8>,
    removed: Items<u8>,
    offset: i64,
    length: i64,
    file: i32,
    partition: i32,
    batch: i32,
}

impl From<&Asset> for RawAsset {
    fn from(asset: &Asset) -> Self {
        Self {
            id: asset.id,
            begin: asset.begin.0,
            end: asset.end.0,
            range: (&asset.range).into(),
            name: asset.name.as_ref().into(),
            added: asset.rebasing.added().as_ref().into(),
            removed: [].as_slice().into(),
            offset: asset.offset,
            length: asset.length,
            file: asset.file,
            partition: asset.partition,
            batch: asset.batch,
        }
    }
}

impl RawAsset {
    pub unsafe fn to_asset(&self) -> Result<Asset, Fault> {
        unsafe {
            Ok(Asset {
                id: self.id,
                begin: Version(self.begin),
                end: Version(self.end),
                range: self.range.to_range(),
                file: self.file,
                partition: self.partition,
                name: self.name.to_bytes(),
                offset: self.offset,
                length: self.length,
                rebasing: Rebasing::new(self.added.to_bytes(), self.removed.as_slice())?,
                batch: self.batch,
            })
        }
    }
}

#[repr(C)]
pub struct RawDated {
    pub version: i64,
    pub sub: u32,
    pub kind: i32,
    pub first: Items<u8>,
    pub second: Items<u8>,
}

#[repr(C)]
pub struct RawSample {
    pub key: Items<u8>,
    pub bytes: i64,
}

#[repr(C)]
pub struct RawRoute {
    pub begin: Items<u8>,
    pub applier: Uid,
}

#[repr(C)]
pub struct RawRangeVersion {
    pub range: Span,
    pub version: i64,
}

pub struct FlowCounters(*mut RawCounters);

impl Counters for FlowCounters {
    fn add(&self, counter: usize, amount: i64) {
        unsafe { crustacean_restore_counters_add(self.0, counter, amount) };
    }
}

impl Drop for FlowCounters {
    fn drop(&mut self) {
        unsafe { crustacean_restore_counters_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowSurroundings {
    pub title: Title,
    pub id: Uid,
    pub host: FlowHost,
    pub database: FlowDatabase,
}

impl Surroundings for FlowSurroundings {
    type Host = FlowHost;
    type Database = FlowDatabase;
    type Counters = FlowCounters;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn database(&self) -> &FlowDatabase {
        &self.database
    }

    fn counters(&self, batch: i32) -> FlowCounters {
        FlowCounters(unsafe { crustacean_restore_counters_new(self.title, self.id, batch) })
    }

    fn usage(&self) -> Option<Usage> {
        let mut usage = Usage::default();
        let is_known = unsafe { crustacean_process_usage(&mut usage) } != 0;
        is_known.then_some(usage)
    }

    fn process_memory(&self) -> i64 {
        unsafe { crustacean_process_memory() }
    }

    fn unique_id(&self) -> Uid {
        unsafe { crustacean_unique_id() }
    }
}
