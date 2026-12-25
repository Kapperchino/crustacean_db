use crustacean_exported::exported;
use std::ffi::c_void;

use crustacean_runtime::host::Operation;
use crustacean_shard_teams::{
    roster::Pick,
    thinning::{Closing, Ground, Kind, Pace, Pressure, Stock, Surplus, Thinning, Watch, Wiggles},
    tracker::Answer,
};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    roster::RawPick,
};

type Collection = *mut c_void;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct RawSurplus {
    position: usize,
    count: usize,
    teams: usize,
    desired: usize,
}

#[repr(C)]
pub struct RawGround {
    collection: Collection,
    distributor: [u64; 2],
    primary: Answer,
    pace: Pace,
    pressure: extern "C-unwind" fn(Collection) -> Pressure,
    pressure_change: extern "C-unwind" fn(Collection) -> *mut RawOperation,
    watch: extern "C-unwind" fn(Collection) -> Watch,
    watch_change: extern "C-unwind" fn(Collection) -> *mut RawOperation,
    ready: extern "C-unwind" fn(Collection) -> *mut RawOperation,
    subset_added: extern "C-unwind" fn(Collection) -> *mut RawOperation,
    discarded_gone: extern "C-unwind" fn(Collection) -> *mut RawOperation,
    clear_discarded: extern "C-unwind" fn(Collection),
    space_pivot: extern "C-unwind" fn(Collection) -> f64,
    stock: extern "C-unwind" fn(Collection, Kind) -> Stock,
    spare: extern "C-unwind" fn(Collection, Kind) -> RawPick,
    discard: extern "C-unwind" fn(Collection, Kind, RawSurplus),
    finished: extern "C-unwind" fn(Collection, Kind, Closing),
}

impl RawGround {
    fn thinning(self) -> Thinning<FlowHost, Self> {
        Thinning {
            host: FlowHost {
                id: self.distributor,
            },
            pace: self.pace,
            primary: self.primary,
            ground: self,
        }
    }
}

impl Ground for RawGround {
    fn pressure(&self) -> Pressure {
        (self.pressure)(self.collection)
    }

    fn pressure_change(&self) -> Operation<()> {
        finished((self.pressure_change)(self.collection))
    }

    fn watch(&self) -> Watch {
        (self.watch)(self.collection)
    }

    fn watch_change(&self) -> Operation<()> {
        finished((self.watch_change)(self.collection))
    }

    fn ready(&self) -> Operation<()> {
        finished((self.ready)(self.collection))
    }

    fn subset_added(&self) -> Operation<()> {
        finished((self.subset_added)(self.collection))
    }

    fn discarded_gone(&self) -> Operation<()> {
        finished((self.discarded_gone)(self.collection))
    }

    fn clear_discarded(&self) {
        (self.clear_discarded)(self.collection);
    }

    fn space_pivot(&self) -> f64 {
        (self.space_pivot)(self.collection)
    }

    fn stock(&self, kind: Kind) -> Stock {
        (self.stock)(self.collection, kind)
    }

    fn spare(&self, kind: Kind) -> Option<Pick> {
        (self.spare)(self.collection, kind).pick()
    }

    fn discard(&self, kind: Kind, surplus: Surplus) {
        let surplus = RawSurplus {
            position: surplus.pick.position,
            count: surplus.pick.count,
            teams: surplus.teams,
            desired: surplus.desired,
        };
        (self.discard)(self.collection, kind, surplus);
    }

    fn finished(&self, kind: Kind, closing: Closing) {
        (self.finished)(self.collection, kind, closing);
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_thinning_calm(
    ground: RawGround,
    extra: f64,
    wiggles: Wiggles,
    completion: RawCompletion,
) -> u64 {
    let thinning = ground.thinning();
    completion.run(async move { thinning.calm(extra, wiggles).await })
}

#[exported]
pub extern "C-unwind" fn crustacean_thinning_clear_discarded(
    ground: RawGround,
    completion: RawCompletion,
) -> u64 {
    let thinning = ground.thinning();
    completion.run(async move { thinning.clear_discarded().await })
}

#[exported]
pub extern "C-unwind" fn crustacean_thinning_run(
    ground: RawGround,
    kind: Kind,
    completion: RawCompletion,
) -> u64 {
    let thinning = ground.thinning();
    completion.run(async move { thinning.thin(kind).await })
}
