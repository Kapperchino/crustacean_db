use std::{cell::RefCell, ptr::NonNull};

use bytes::Bytes;
use crustacean_exported::exported;
use crustacean_runtime::{host::Operation, promise::Promised};
use crustacean_storage_server::{
    estate::Tenancy,
    oversight::{
        FetchRecords, FetchTuning, Holding, Holdings, Mapping, Running, ShardedEngine,
        compare_with_engine, report_fetches,
    },
    shard_inquiry::{ShardInquiry, Standing, inquire},
    tenant_span::{first_tenant_from, tenants_within},
};
use futures::{
    FutureExt, TryFutureExt,
    future::{try_join, try_join_all},
};

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items, Span, collected, flagged},
    storage_estate::FlowEstate,
};

#[repr(C)]
pub struct RawInquiry {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawRecords {
    _opaque: [u8; 0],
}

#[repr(C)]
pub struct RawEngine {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawFetch {
    since: f64,
    range: Span,
}

impl From<RawFetch> for Running {
    fn from(raw: RawFetch) -> Self {
        Self {
            since: raw.since,
            range: unsafe { raw.range.to_range() },
        }
    }
}

#[repr(C)]
struct RawHolding {
    range: Span,
    shard: Items<u8>,
}

impl From<RawHolding> for Holding {
    fn from(raw: RawHolding) -> Self {
        Self {
            range: unsafe { raw.range.to_range() },
            shard: Bytes::copy_from_slice(unsafe { raw.shard.as_slice() }),
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_shard_inquiry_drop(source: *mut RawInquiry);
    fn crustacean_shard_inquiry_standings(source: *mut RawInquiry, found: Collector<Standing>);
    fn crustacean_shard_inquiry_estate(source: *mut RawInquiry) -> *const FlowEstate;
    fn crustacean_shard_inquiry_range(source: *mut RawInquiry) -> Span;
    fn crustacean_shard_inquiry_is_for_reading(source: *mut RawInquiry) -> i32;

    fn crustacean_shard_inquiry_await_assignment(source: *mut RawInquiry);
    fn crustacean_shard_inquiry_settled(source: *mut RawInquiry) -> *mut RawOperation;
    fn crustacean_shard_inquiry_answer(source: *mut RawInquiry);
    fn crustacean_shard_inquiry_expire(source: *mut RawInquiry);
    fn crustacean_fetch_records_drop(source: *mut RawRecords);
    fn crustacean_fetch_records_tuning(source: *mut RawRecords) -> FetchTuning;
    fn crustacean_fetch_records_running(source: *mut RawRecords, found: Collector<RawFetch>);
    fn crustacean_fetch_records_lose_track(source: *mut RawRecords);
    fn crustacean_sharded_engine_interval(source: *mut RawEngine) -> f64;
    fn crustacean_sharded_engine_is_changing(source: *mut RawEngine) -> i32;
    fn crustacean_sharded_engine_assigned(source: *mut RawEngine, found: Collector<RawHolding>);
    fn crustacean_sharded_engine_stored(source: *mut RawEngine, found: Collector<RawHolding>);
}

struct FlowInquiry {
    source: NonNull<RawInquiry>,
    host: FlowHost,
    arrivals: RefCell<Vec<Promised<()>>>,
}

impl FlowInquiry {
    fn raw(&self) -> *mut RawInquiry {
        self.source.as_ptr()
    }
}

impl Drop for FlowInquiry {
    fn drop(&mut self) {
        unsafe { crustacean_shard_inquiry_drop(self.raw()) };
    }
}

impl ShardInquiry for FlowInquiry {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }
    fn standings(&self) -> Vec<Standing> {
        collected(|found| unsafe { crustacean_shard_inquiry_standings(self.raw(), found) })
    }
    fn await_shard(&self, index: usize) {
        let range = unsafe { crustacean_shard_inquiry_range(self.raw()).to_range() };
        let lots = unsafe { &*crustacean_shard_inquiry_estate(self.raw()) }.within(&range);
        let for_reading = unsafe { crustacean_shard_inquiry_is_for_reading(self.raw()) } != 0;
        match lots.get(index).map(|lot| &lot.shard.tenancy) {
            Some(Tenancy::Arriving(arriving)) => {
                self.arrivals.borrow_mut().push(match for_reading {
                    true => arriving.opened(),
                    false => arriving.copied(),
                });
            }
            Some(Tenancy::MovingIn(mover)) => {
                self.arrivals.borrow_mut().push(match for_reading {
                    true => mover.moving().opened(),
                    false => mover.moving().copied(),
                });
            }
            Some(Tenancy::Unassigned | Tenancy::Readable) | None => {}
        }
    }
    fn await_assignment(&self) {
        unsafe { crustacean_shard_inquiry_await_assignment(self.raw()) };
    }
    fn settled(&self) -> Operation<()> {
        let others = finished(unsafe { crustacean_shard_inquiry_settled(self.raw()) });
        let arrivals = try_join_all(self.arrivals.take());
        try_join(arrivals, others).map_ok(|_| ()).boxed_local()
    }
    fn answer(&self) {
        unsafe { crustacean_shard_inquiry_answer(self.raw()) };
    }
    fn expire(&self) {
        unsafe { crustacean_shard_inquiry_expire(self.raw()) };
    }
}

struct FlowRecords {
    source: NonNull<RawRecords>,
    host: FlowHost,
}

impl FlowRecords {
    fn raw(&self) -> *mut RawRecords {
        self.source.as_ptr()
    }
}

impl Drop for FlowRecords {
    fn drop(&mut self) {
        unsafe { crustacean_fetch_records_drop(self.raw()) };
    }
}

impl FetchRecords for FlowRecords {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }
    fn tuning(&self) -> FetchTuning {
        unsafe { crustacean_fetch_records_tuning(self.raw()) }
    }
    fn running(&self) -> Vec<Running> {
        collected(|found| unsafe { crustacean_fetch_records_running(self.raw(), found) })
    }
    fn lose_track(&self) {
        unsafe { crustacean_fetch_records_lose_track(self.raw()) };
    }
}

struct FlowEngine {
    source: NonNull<RawEngine>,
    host: FlowHost,
}

impl FlowEngine {
    fn raw(&self) -> *mut RawEngine {
        self.source.as_ptr()
    }
}

impl ShardedEngine for FlowEngine {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }
    fn interval(&self) -> f64 {
        unsafe { crustacean_sharded_engine_interval(self.raw()) }
    }
    fn mapping(&self) -> Mapping {
        let is_changing = unsafe { crustacean_sharded_engine_is_changing(self.raw()) };
        flagged(is_changing, Mapping::Changing, Mapping::Settled)
    }
    fn assigned(&self) -> Holdings {
        Holdings::coalesced(collected::<_, Holding>(|found| unsafe {
            crustacean_sharded_engine_assigned(self.raw(), found)
        }))
    }
    fn stored(&self) -> Holdings {
        Holdings::coalesced(collected::<_, Holding>(|found| unsafe {
            crustacean_sharded_engine_stored(self.raw(), found)
        }))
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_shard_inquiry_run(
    source: NonNull<RawInquiry>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run::<()>(inquire(FlowInquiry {
        source,
        host,
        arrivals: RefCell::default(),
    }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_fetch_records_run(
    source: NonNull<RawRecords>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    let records = FlowRecords { source, host };
    completion.run::<()>(report_fetches(records).map_ok(|never| match never {}))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_sharded_engine_run(
    source: NonNull<RawEngine>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    let engine = FlowEngine { source, host };
    completion.run::<()>(compare_with_engine(engine).map_ok(|never| match never {}))
}

#[repr(C)]
pub struct RawTenants {
    is_some: i32,
    first: i64,
    last: i64,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_tenants_within(range: Span) -> RawTenants {
    tenants_within(&unsafe { range.to_range() }).map_or(
        RawTenants {
            is_some: 0,
            first: 0,
            last: 0,
        },
        |tenants| RawTenants {
            is_some: 1,
            first: *tenants.start(),
            last: *tenants.end(),
        },
    )
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_storage_first_tenant_from(key: Items<u8>) -> RawTenants {
    let first = first_tenant_from(unsafe { key.as_slice() });
    RawTenants {
        is_some: i32::from(first.is_some()),
        first: first.unwrap_or_default(),
        last: i64::MAX,
    }
}
