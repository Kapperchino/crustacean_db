use crustacean_exported::exported;
use std::{
    ffi::c_void,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    ptr::NonNull,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_shard_movement::{
    caches::{CacheKeeper, watch_caches},
    identity::Id,
    snapshot::{
        cast::{Address, Calling, Part},
        ledger::Ledger,
        studio::{Consent, Depot, Pops, Snapshot, SnapshotRules, Staff, Studio},
    },
    tuning::Switch,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::Items,
    move_database::{FlowDatabase, FlowTransaction, RawDatabase, RawTransaction},
    tracking::{RawRequest, Request},
};

const UNNAMED: FlowHost = FlowHost { id: [0, 0] };

#[repr(C)]
pub struct RawStudio {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawLog {
    opaque: [u8; 0],
}

#[repr(C)]
pub struct RawWorker {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawCache {
    opaque: [u8; 0],
}

#[derive(Clone, Copy)]
#[repr(C)]
struct RawAddress {
    host: [u8; 16],
    length: i32,
    port: u16,
    flags: u16,
}

#[repr(C)]
struct RawDepot {
    id: Id,
    address: RawAddress,
    datacenter: *const Items<u8>,
}

#[repr(C)]
struct RawStaff {
    worker: *mut RawWorker,
    address: RawAddress,
    other_address: RawAddress,
    calling: Calling,
}

type Visit<T> = extern "C-unwind" fn(*mut c_void, T);

unsafe extern "C-unwind" {
    fn crustacean_studio_close(studio: *mut RawStudio);
    fn crustacean_studio_rules() -> SnapshotRules;
    fn crustacean_studio_switch(studio: *mut RawStudio, wanted: Switch, snapshot: Id) -> Consent;
    fn crustacean_studio_recovery(studio: *mut RawStudio) -> *mut RawOperation;
    fn crustacean_studio_open_database(studio: *mut RawStudio) -> NonNull<RawDatabase>;
    fn crustacean_studio_logs(
        studio: *mut RawStudio,
        context: *mut c_void,
        visit: Visit<*mut RawLog>,
    );
    fn crustacean_studio_team_size(transaction: *mut RawTransaction) -> *mut RawOperation;
    fn crustacean_studio_depot(
        listing: Items<u8>,
        context: *mut c_void,
        visit: Visit<&RawDepot>,
    ) -> *mut RawOperation;
    fn crustacean_studio_staff(studio: *mut RawStudio) -> *mut RawOperation;
    fn crustacean_staff_take(staff: u64, context: *mut c_void, visit: Visit<&RawStaff>);
    fn crustacean_studio_main_datacenter(
        studio: *mut RawStudio,
        context: *mut c_void,
        visit: Visit<Items<u8>>,
    );
    fn crustacean_studio_coordinators(connection: Items<u8>) -> *mut RawOperation;
    fn crustacean_addresses_take(addresses: u64, context: *mut c_void, visit: Visit<RawAddress>);
    fn crustacean_snapshot_log_close(log: *mut RawLog);
    fn crustacean_snapshot_log_address(log: *mut RawLog) -> RawAddress;
    fn crustacean_snapshot_log_set_pops(
        log: *mut RawLog,
        wanted: Pops,
        snapshot: Id,
    ) -> *mut RawOperation;
    fn crustacean_worker_close(worker: *mut RawWorker);
    fn crustacean_worker_capture(
        worker: *mut RawWorker,
        part: Part,
        payload: Items<u8>,
        snapshot: Id,
    ) -> *mut RawOperation;
    fn crustacean_snapshot_answer(request: *mut RawRequest, outcome: Outcome);
    fn crustacean_cache_open(listing: Items<u8>) -> Outcome;
    fn crustacean_cache_close(cache: *mut RawCache);
    fn crustacean_cache_loss(cache: *mut RawCache) -> *mut RawOperation;
}

impl RawAddress {
    fn to_address(self) -> Option<Address> {
        let [a, b, c, d, ..] = self.host;
        let host = match self.length {
            0 => None,
            4 => Some(IpAddr::V4(Ipv4Addr::new(a, b, c, d))),
            _ => Some(IpAddr::V6(Ipv6Addr::from(self.host))),
        };
        host.map(|host| Address {
            flags: self.flags,
            host,
            port: self.port,
        })
    }

    fn present(self) -> Address {
        self.to_address().expect("a process has an address")
    }
}

unsafe fn keep<T>(context: *mut c_void, item: T) {
    unsafe { &mut *context.cast::<Vec<T>>() }.push(item);
}

fn kept<T>(take: impl FnOnce(*mut c_void)) -> Vec<T> {
    let mut items: Vec<T> = Vec::new();
    take((&raw mut items).cast());
    items
}

struct Line(*mut RawLog);

impl Drop for Line {
    fn drop(&mut self) {
        unsafe { crustacean_snapshot_log_close(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowLog(Rc<Line>);

struct Desk(*mut RawWorker);

impl Drop for Desk {
    fn drop(&mut self) {
        unsafe { crustacean_worker_close(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowWorker(Rc<Desk>);

extern "C-unwind" fn keep_log(context: *mut c_void, log: *mut RawLog) {
    unsafe { keep(context, FlowLog(Rc::new(Line(log)))) };
}

extern "C-unwind" fn keep_depot(context: *mut c_void, raw: &RawDepot) {
    let datacenter = unsafe { raw.datacenter.as_ref() };
    let depot = Depot {
        id: raw.id,
        address: raw.address.present(),
        datacenter: datacenter.map(|name| unsafe { name.to_bytes() }),
    };
    unsafe { keep(context, depot) };
}

extern "C-unwind" fn keep_staff(context: *mut c_void, raw: &RawStaff) {
    let staff = Staff {
        worker: FlowWorker(Rc::new(Desk(raw.worker))),
        address: raw.address.present(),
        other_address: raw.other_address.to_address(),
        calling: raw.calling,
    };
    unsafe { keep(context, staff) };
}

extern "C-unwind" fn keep_name(context: *mut c_void, name: Items<u8>) {
    unsafe { keep(context, name.to_bytes()) };
}

extern "C-unwind" fn keep_address(context: *mut c_void, address: RawAddress) {
    unsafe { keep(context, address.present()) };
}

struct Premises {
    raw: *mut RawStudio,
    rules: SnapshotRules,
}

impl Drop for Premises {
    fn drop(&mut self) {
        unsafe { crustacean_studio_close(self.raw) };
    }
}

#[derive(Clone)]
pub struct FlowStudio(Rc<Premises>);

impl FlowStudio {
    fn raw(&self) -> *mut RawStudio {
        self.0.raw
    }
}

impl Hosted for FlowStudio {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &UNNAMED
    }
}

impl Studio for FlowStudio {
    type Database = FlowDatabase;
    type Worker = FlowWorker;
    type Log = FlowLog;

    fn rules(&self) -> &SnapshotRules {
        &self.0.rules
    }

    fn switch_distribution(&self, wanted: Switch, snapshot: Id) -> Consent {
        unsafe { crustacean_studio_switch(self.raw(), wanted, snapshot) }
    }

    fn recovery(&self) -> Operation<()> {
        finished(unsafe { crustacean_studio_recovery(self.raw()) })
    }

    fn open_database(&self) -> FlowDatabase {
        unsafe { FlowDatabase::received(crustacean_studio_open_database(self.raw())) }
    }

    fn logs(&self) -> Vec<FlowLog> {
        kept(|context| unsafe { crustacean_studio_logs(self.raw(), context, keep_log) })
    }

    fn log_address(&self, FlowLog(log): &FlowLog) -> Address {
        unsafe { crustacean_snapshot_log_address(log.0) }.present()
    }

    fn set_pops(&self, FlowLog(log): &FlowLog, wanted: Pops, snapshot: Id) -> Operation<()> {
        finished(unsafe { crustacean_snapshot_log_set_pops(log.0, wanted, snapshot) })
    }

    fn team_size(&self, transaction: &FlowTransaction) -> Operation<i32> {
        started(unsafe { crustacean_studio_team_size(transaction.raw()) })
            .map_ok(|size| size as i32)
            .boxed_local()
    }

    fn depot(&self, listing: &Bytes) -> Result<Depot, Fault> {
        let listing = Items::from(listing.as_ref());
        let mut outcome = None;
        let depots = kept(|context| {
            let read = unsafe { crustacean_studio_depot(listing, context, keep_depot) };
            outcome = finished(read).now_or_never();
        });
        outcome.expect("a listing is read at once")?;
        Ok(depots.into_iter().next().expect("a listing names a server"))
    }

    fn staff(&self) -> Operation<Vec<Staff<FlowWorker>>> {
        started(unsafe { crustacean_studio_staff(self.raw()) })
            .map_ok(|staff| {
                kept(|context| unsafe { crustacean_staff_take(staff, context, keep_staff) })
            })
            .boxed_local()
    }

    fn main_datacenter(&self) -> Option<Bytes> {
        let names = kept(|context| unsafe {
            crustacean_studio_main_datacenter(self.raw(), context, keep_name);
        });
        names.into_iter().next()
    }

    fn coordinators(&self, connection: &Bytes) -> Operation<Vec<Address>> {
        let connection = Items::from(connection.as_ref());
        started(unsafe { crustacean_studio_coordinators(connection) })
            .map_ok(|found| {
                kept(|context| unsafe { crustacean_addresses_take(found, context, keep_address) })
            })
            .boxed_local()
    }

    fn capture(
        &self,
        FlowWorker(worker): &FlowWorker,
        part: Part,
        snapshot: &Snapshot,
    ) -> Operation<()> {
        let payload = Items::from(snapshot.payload.as_ref());
        finished(unsafe { crustacean_worker_capture(worker.0, part, payload, snapshot.id) })
    }
}

type FlowLedger = Ledger<FlowStudio>;

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ledger_open(studio: *mut RawStudio) -> *mut FlowLedger {
    let premises = Premises {
        raw: studio,
        rules: unsafe { crustacean_studio_rules() },
    };
    Box::into_raw(Box::new(Ledger::new(FlowStudio(Rc::new(premises)))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ledger_close(ledger: *mut FlowLedger) {
    unsafe { Box::from_raw(ledger) }.close();
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_ledger_request(
    ledger: &FlowLedger,
    snapshot: Id,
    payload: Items<u8>,
    request: *mut RawRequest,
    completion: RawCompletion,
) -> u64 {
    let snapshot = Snapshot {
        id: snapshot,
        payload: unsafe { payload.to_bytes() },
    };
    let request = Request(request);
    let answer = Box::new(move |result: Result<(), _>| {
        let outcome = Outcome::from(result.map(|()| 0));
        unsafe { crustacean_snapshot_answer(request.raw(), outcome) };
    });
    completion.run(ledger.clone().request(snapshot, answer))
}

struct FlowCache(*mut RawCache);

impl Drop for FlowCache {
    fn drop(&mut self) {
        unsafe { crustacean_cache_close(self.0) };
    }
}

#[derive(Clone)]
struct FlowKeeper(FlowDatabase);

impl Hosted for FlowKeeper {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &UNNAMED
    }
}

impl CacheKeeper for FlowKeeper {
    type Database = FlowDatabase;
    type Cache = FlowCache;

    fn database(&self) -> &FlowDatabase {
        &self.0
    }

    fn cache(&self, listing: &Bytes) -> Result<FlowCache, Fault> {
        let opened = unsafe { crustacean_cache_open(Items::from(listing.as_ref())) };
        Ok(FlowCache(opened.result()? as *mut RawCache))
    }

    fn loss(&self, cache: &FlowCache) -> Operation<()> {
        finished(unsafe { crustacean_cache_loss(cache.0) })
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_caches_watch(
    database: NonNull<RawDatabase>,
    completion: RawCompletion,
) -> u64 {
    completion.run(watch_caches(FlowKeeper(unsafe {
        FlowDatabase::retained(database)
    })))
}
