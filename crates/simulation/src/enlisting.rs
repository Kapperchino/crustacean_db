use std::{ffi::c_void, rc::Rc};

use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_shard_teams::{
    enlisting::{
        Aftermath, Agency, Board, Call, Candidate, Hired, Muster, Office, Order, Patience,
        Preference, Role, Store, Survey, Tenant, Worker, enlist, keep_posted, recruit,
    },
    pairing::{Pairing, Partner, Zone},
    recruiting::{Address, Resident, Twins},
    roster::ServerId,
    tracker::Answer,
};
use futures::TryFutureExt;

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Collector, Items, collected, written},
    wiggle::RawFound,
};

type Context = *mut c_void;

#[repr(C)]
pub struct RawAttributeText {
    text: Items<u8>,
    is_present: Answer,
}

impl RawAttributeText {
    fn bytes(&self) -> Option<bytes::Bytes> {
        match self.is_present {
            Answer::Yes => Some(unsafe { self.text.to_bytes() }),
            Answer::No => None,
        }
    }
}

#[repr(C)]
pub struct RawWorker {
    home: Address,
    id: Items<u8>,
    address: Items<u8>,
    locality: Items<u8>,
    datacenter: RawAttributeText,
    hall: RawAttributeText,
}

fn text(items: &Items<u8>) -> String {
    String::from_utf8_lossy(unsafe { items.as_slice() }).into_owned()
}

impl From<RawWorker> for Worker {
    fn from(raw: RawWorker) -> Self {
        Self {
            id: text(&raw.id),
            home: raw.home,
            address: text(&raw.address),
            locality: text(&raw.locality),
            zone: Zone {
                datacenter: raw.datacenter.bytes(),
                hall: raw.hall.bytes(),
            },
        }
    }
}

#[repr(C)]
pub struct RawTenant {
    resident: Resident,
    address: Items<u8>,
}

impl From<RawTenant> for Tenant {
    fn from(raw: RawTenant) -> Self {
        Self {
            resident: raw.resident,
            address: text(&raw.address),
        }
    }
}

#[repr(C)]
pub struct RawHired {
    outcome: Outcome,
    server: ServerId,
    version: i64,
}

unsafe extern "C" {
    fn crustacean_enlisting_worker(candidate: Context, worker: Collector<RawWorker>);
    fn crustacean_enlisting_forget(candidate: Context);
    fn crustacean_enlisting_hired(hired: Context) -> RawHired;
    fn crustacean_enlisting_dismiss(hired: Context);
}

pub struct FlowCandidate {
    raw: Context,
    worker: Worker,
}

impl FlowCandidate {
    unsafe fn received(raw: Context) -> Result<Self, Fault> {
        let workers: Vec<Worker> =
            collected(|worker| unsafe { crustacean_enlisting_worker(raw, worker) });
        workers
            .into_iter()
            .next()
            .map(|worker| Self { raw, worker })
            .ok_or_else(|| Fault::violated("a candidate is one worker"))
    }
}

impl Candidate for FlowCandidate {
    fn worker(&self) -> Worker {
        self.worker.clone()
    }
}

impl Drop for FlowCandidate {
    fn drop(&mut self) {
        unsafe { crustacean_enlisting_forget(self.raw) };
    }
}

pub struct FlowHired(Context);

impl Hired for FlowHired {
    fn outcome(&self) -> Result<Partner, Fault> {
        let hired = unsafe { crustacean_enlisting_hired(self.0) };
        hired.outcome.finished().map(|()| Partner {
            server: hired.server,
            version: hired.version,
        })
    }
}

impl Drop for FlowHired {
    fn drop(&mut self) {
        unsafe { crustacean_enlisting_dismiss(self.0) };
    }
}

#[repr(C)]
pub struct RawOrder {
    request: ServerId,
    interface: ServerId,
    store: Store,
    has_partner: Answer,
    partner: ServerId,
    version: i64,
}

impl From<Order> for RawOrder {
    fn from(order: Order) -> Self {
        let partner = order.partner.unwrap_or(Partner {
            server: ServerId { high: 0, low: 0 },
            version: 0,
        });
        Self {
            request: order.request,
            interface: order.interface,
            store: order.store,
            has_partner: match order.partner {
                Some(_) => Answer::Yes,
                None => Answer::No,
            },
            partner: partner.server,
            version: partner.version,
        }
    }
}

#[repr(C)]
pub struct RawOffice {
    context: Context,
    candidate: Context,
    distributor: [u64; 2],
    primary: Answer,
    retry: f64,
    twin: f64,
    release: extern "C-unwind" fn(Context),
    openings: extern "C-unwind" fn(Context) -> i32,
    set_openings: extern "C-unwind" fn(Context, i32),
    admits: extern "C-unwind" fn(Context, Context) -> Answer,
    unique_id: extern "C-unwind" fn() -> ServerId,
    reserve: extern "C-unwind" fn(Context, Context, ServerId),
    dismiss: extern "C-unwind" fn(Context, Context, ServerId),
    preference: extern "C-unwind" fn(Context, Context) -> Preference,
    store_name: extern "C-unwind" fn(Context, Store, Collector<Items<u8>>),
    hire: extern "C-unwind" fn(Context, Context, RawOrder) -> *mut RawOperation,
    knows: extern "C-unwind" fn(Context, ServerId) -> Answer,
    add: extern "C-unwind" fn(Context, Context, Context),
    stop_waiting: extern "C-unwind" fn(Context),
    recruit_again: extern "C-unwind" fn(Context),
}

impl Drop for RawOffice {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowOffice {
    host: FlowHost,
    candidate: FlowCandidate,
    raw: RawOffice,
}

impl FlowOffice {
    unsafe fn received(raw: RawOffice) -> Result<Self, Fault> {
        Ok(Self {
            host: FlowHost {
                id: raw.distributor,
            },
            candidate: unsafe { FlowCandidate::received(raw.candidate) }?,
            raw,
        })
    }
}

impl Office for FlowOffice {
    type Host = FlowHost;
    type Candidate = FlowCandidate;
    type Hired = FlowHired;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn primary(&self) -> Answer {
        self.raw.primary
    }

    fn patience(&self) -> Patience {
        Patience {
            retry: self.raw.retry,
            twin: self.raw.twin,
        }
    }

    fn candidate(&self) -> &FlowCandidate {
        &self.candidate
    }

    fn openings(&self) -> i32 {
        (self.raw.openings)(self.raw.context)
    }

    fn set_openings(&self, openings: i32) {
        (self.raw.set_openings)(self.raw.context, openings);
    }

    fn admits(&self) -> Answer {
        (self.raw.admits)(self.raw.context, self.candidate.raw)
    }

    fn unique_id(&self) -> ServerId {
        (self.raw.unique_id)()
    }

    fn reserve(&self, interface: ServerId) {
        (self.raw.reserve)(self.raw.context, self.candidate.raw, interface);
    }

    fn release(&self, interface: ServerId) {
        (self.raw.dismiss)(self.raw.context, self.candidate.raw, interface);
    }

    fn preference(&self) -> Preference {
        (self.raw.preference)(self.raw.context, self.candidate.raw)
    }

    fn store_name(&self, store: Store) -> String {
        written(|name| (self.raw.store_name)(self.raw.context, store, name))
    }

    fn hire(&self, order: Order) -> Operation<FlowHired> {
        let hired = (self.raw.hire)(self.raw.context, self.candidate.raw, order.into());
        Box::pin(started(hired).map_ok(|hired| FlowHired(hired as Context)))
    }

    fn knows(&self, server: ServerId) -> Answer {
        (self.raw.knows)(self.raw.context, server)
    }

    fn add(&self, hired: &FlowHired) {
        (self.raw.add)(self.raw.context, self.candidate.raw, hired.0);
    }

    fn stop_waiting(&self) {
        (self.raw.stop_waiting)(self.raw.context);
    }

    fn recruit_again(&self) {
        (self.raw.recruit_again)(self.raw.context);
    }
}

#[repr(C)]
pub struct RawBoard {
    collection: Context,
    distributor: [u64; 2],
    primary: Answer,
    idle_delay: f64,
    topic: extern "C-unwind" fn(Context, Collector<Items<u8>>),
    openings: extern "C-unwind" fn(Context) -> i32,
    openings_changed: extern "C-unwind" fn(Context) -> *mut RawOperation,
    role: extern "C-unwind" fn(Context) -> Role,
}

struct FlowBoard {
    host: FlowHost,
    raw: RawBoard,
}

impl Board for FlowBoard {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn primary(&self) -> Answer {
        self.raw.primary
    }

    fn topic(&self) -> String {
        written(|topic| (self.raw.topic)(self.raw.collection, topic))
    }

    fn idle_delay(&self) -> f64 {
        self.raw.idle_delay
    }

    fn openings(&self) -> i32 {
        (self.raw.openings)(self.raw.collection)
    }

    fn openings_changed(&self) -> Operation<()> {
        finished((self.raw.openings_changed)(self.raw.collection))
    }

    fn role(&self) -> Role {
        (self.raw.role)(self.raw.collection)
    }
}

#[repr(C)]
pub struct RawAgency {
    context: Context,
    distributor: [u64; 2],
    primary: Answer,
    check_interval: f64,
    spin_delay: f64,
    release: extern "C-unwind" fn(Context),
    tenants: extern "C-unwind" fn(Context, Collector<RawTenant>),
    recruiting: extern "C-unwind" fn(Context, Collector<Address>),
    excluded: extern "C-unwind" fn(Context, Collector<Address>),
    invalid: extern "C-unwind" fn(Context, Collector<Address>),
    name: extern "C-unwind" fn(Address, Collector<Items<u8>>),
    muster: extern "C-unwind" fn(Context) -> Muster,
    twins: extern "C-unwind" fn(Context, i32) -> Twins,
    set_role: extern "C-unwind" fn(Context, Role),
    ready: extern "C-unwind" fn(Context) -> *mut RawOperation,
    call: extern "C-unwind" fn(Context, *const Address, usize, Answer) -> *mut RawOperation,
    controller_changed: extern "C-unwind" fn(Context) -> *mut RawOperation,
    health_changed: extern "C-unwind" fn(Context) -> *mut RawOperation,
    restarted: extern "C-unwind" fn(Context) -> *mut RawOperation,
    enlist: extern "C-unwind" fn(Context, Context, Role, *const Pairing),
    doomed_twin: extern "C-unwind" fn(Context, usize) -> RawFound,
    kill_twin: extern "C-unwind" fn(Context, usize) -> Aftermath,
}

impl Drop for RawAgency {
    fn drop(&mut self) {
        (self.release)(self.context);
    }
}

struct FlowAgency {
    host: FlowHost,
    raw: RawAgency,
}

impl Agency for FlowAgency {
    type Host = FlowHost;
    type Candidate = FlowCandidate;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn primary(&self) -> Answer {
        self.raw.primary
    }

    fn check_interval(&self) -> f64 {
        self.raw.check_interval
    }

    fn spin_delay(&self) -> f64 {
        self.raw.spin_delay
    }

    fn survey(&self) -> Survey {
        let context = self.raw.context;
        Survey {
            tenants: collected(|tenants| (self.raw.tenants)(context, tenants)),
            recruiting: collected(|addresses| (self.raw.recruiting)(context, addresses)),
            excluded: collected(|addresses| (self.raw.excluded)(context, addresses)),
            invalid: collected(|addresses| (self.raw.invalid)(context, addresses)),
        }
    }

    fn name(&self, address: Address) -> String {
        written(|name| (self.raw.name)(address, name))
    }

    fn muster(&self) -> Muster {
        (self.raw.muster)(self.raw.context)
    }

    fn twins(&self, missing: i32) -> Twins {
        (self.raw.twins)(self.raw.context, missing)
    }

    fn set_role(&self, role: Role) {
        (self.raw.set_role)(self.raw.context, role);
    }

    fn ready(&self) -> Operation<()> {
        finished((self.raw.ready)(self.raw.context))
    }

    fn call(&self, call: &Call) -> Operation<Rc<FlowCandidate>> {
        let excluded: Vec<_> = call.excluded.iter().copied().collect();
        let (first, count) = (excluded.as_ptr(), excluded.len());
        let answer = started((self.raw.call)(
            self.raw.context,
            first,
            count,
            call.critical,
        ));
        Box::pin(async move {
            let candidate = answer.await? as Context;
            unsafe { FlowCandidate::received(candidate) }.map(Rc::new)
        })
    }

    fn controller_changed(&self) -> Operation<()> {
        finished((self.raw.controller_changed)(self.raw.context))
    }

    fn health_changed(&self) -> Operation<()> {
        finished((self.raw.health_changed)(self.raw.context))
    }

    fn restarted(&self) -> Operation<()> {
        finished((self.raw.restarted)(self.raw.context))
    }

    fn enlist(&self, candidate: &FlowCandidate, role: Role, pairing: Rc<Pairing>) {
        let pairing = Rc::into_raw(pairing);
        (self.raw.enlist)(self.raw.context, candidate.raw, role, pairing);
    }

    fn doomed_twin(&self, place: usize) -> Option<ServerId> {
        (self.raw.doomed_twin)(self.raw.context, place).into()
    }

    fn kill_twin(&self, place: usize) -> Aftermath {
        (self.raw.kill_twin)(self.raw.context, place)
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_enlisting_run(
    office: RawOffice,
    role: Role,
    pairing: *const Pairing,
    completion: RawCompletion,
) -> u64 {
    let pairing = unsafe { Rc::from_raw(pairing) };
    let office = unsafe { FlowOffice::received(office) };
    completion.run(async move { enlist(office?, role, pairing).await })
}

#[exported]
pub extern "C-unwind" fn crustacean_enlisting_keep_posted(
    raw: RawBoard,
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: raw.distributor,
    };
    completion.run(keep_posted(FlowBoard { host, raw }))
}

#[exported]
pub extern "C-unwind" fn crustacean_enlisting_recruit(
    raw: RawAgency,
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: raw.distributor,
    };
    completion.run(recruit(FlowAgency { host, raw }))
}
