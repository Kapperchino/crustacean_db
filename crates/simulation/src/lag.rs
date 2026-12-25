use std::ffi::c_void;

use crustacean_cluster_controller::{
    configuration::Extent,
    incumbents::{LogPlace, Stage},
    lag::{
        Journal, LagTracker, Landscape, LogIndex, Regions, Representatives, Side, Sighting,
        Yardstick,
    },
};
use crustacean_exported::exported;
use crustacean_runtime::host::Operation;
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Items, flagged},
};

#[repr(C)]
pub struct RawLogIndex {
    set: usize,
    log: usize,
}

#[repr(C)]
pub struct RawSighting {
    index: RawLogIndex,
    remote: i32,
}

#[repr(C)]
pub struct RawLandscape {
    stage: i32,
    single_region: i32,
    logs: Items<RawSighting>,
}

type ReceiveLandscape = extern "C-unwind" fn(*mut c_void, &RawLandscape);
type Act = extern "C-unwind" fn(*mut c_void);
type Begin = extern "C-unwind" fn(*mut c_void) -> *mut RawOperation;

#[repr(C)]
pub struct RawRegions {
    context: *mut c_void,
    id: [u64; 2],
    landscape: extern "C-unwind" fn(*mut c_void, *mut c_void, ReceiveLandscape),
    change: Begin,
    engage: extern "C-unwind" fn(*mut c_void, Option<&RawLogIndex>, Option<&RawLogIndex>),
    upheaval: Begin,
    measure_primary: Begin,
    measure_remote: Begin,
    forget: Act,
    publish: extern "C-unwind" fn(*mut c_void, i64),
    reconsider: Act,
    release: Act,
    interval: f64,
    silence: f64,
    tolerated: i64,
}

impl From<&RawLogIndex> for LogIndex {
    fn from(raw: &RawLogIndex) -> Self {
        Self {
            set: raw.set,
            log: raw.log,
        }
    }
}

impl From<LogIndex> for RawLogIndex {
    fn from(index: LogIndex) -> Self {
        Self {
            set: index.set,
            log: index.log,
        }
    }
}

impl From<&RawSighting> for Sighting {
    fn from(raw: &RawSighting) -> Self {
        Self {
            place: flagged(raw.remote, LogPlace::Remote, LogPlace::Primary),
            index: LogIndex::from(&raw.index),
        }
    }
}

extern "C-unwind" fn take_landscape(receiver: *mut c_void, raw: &RawLandscape) {
    let receiver = unsafe { &mut *receiver.cast::<Option<Landscape>>() };
    let logs = unsafe { raw.logs.as_slice() }.iter();
    *receiver = Some(Landscape {
        stage: Stage::from(raw.stage),
        extent: flagged(raw.single_region, Extent::OneRegion, Extent::ManyRegions),
        logs: logs.map(Sighting::from).collect(),
    });
}

struct FlowRegions {
    host: FlowHost,
    raw: RawRegions,
}

impl Regions for FlowRegions {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn landscape(&self) -> Landscape {
        let mut landscape: Option<Landscape> = None;
        let receiver = (&raw mut landscape).cast();
        (self.raw.landscape)(self.raw.context, receiver, take_landscape);
        landscape.expect("the controller always knows its logs")
    }

    fn change(&self) -> Operation<()> {
        finished((self.raw.change)(self.raw.context))
    }

    fn engage(&self, representatives: Representatives) {
        let primary = representatives.primary.map(RawLogIndex::from);
        let remote = representatives.remote.map(RawLogIndex::from);
        (self.raw.engage)(self.raw.context, primary.as_ref(), remote.as_ref());
    }

    fn upheaval(&self) -> Operation<()> {
        finished((self.raw.upheaval)(self.raw.context))
    }

    fn measure(&self, side: Side) -> Operation<i64> {
        let measure = match side {
            Side::Primary => self.raw.measure_primary,
            Side::Remote => self.raw.measure_remote,
        };
        started(measure(self.raw.context))
            .map_ok(u64::cast_signed)
            .boxed_local()
    }

    fn forget(&self) {
        (self.raw.forget)(self.raw.context);
    }

    fn publish(&self, difference: i64) {
        (self.raw.publish)(self.raw.context, difference);
    }

    fn reconsider(&self) {
        (self.raw.reconsider)(self.raw.context);
    }
}

impl Drop for FlowRegions {
    fn drop(&mut self) {
        (self.raw.release)(self.raw.context);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_track_lag(raw: RawRegions, completion: RawCompletion) -> u64 {
    let tracker = LagTracker {
        journal: Journal::silent_for(raw.silence),
        yardstick: Yardstick {
            interval: raw.interval,
            tolerated: raw.tolerated,
        },
        regions: FlowRegions {
            host: FlowHost { id: raw.id },
            raw,
        },
    };
    completion.run(tracker.track())
}
