use crustacean_exported::exported;
use std::{
    cell::Cell,
    ffi::{CStr, c_char, c_void},
    ptr::NonNull,
    rc::Rc,
};

use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_shard_movement::{
    identity::Id,
    lease::Lease,
    scrub::{
        desk::{Answer, Desk, Opening, Order},
        office::{
            Census, Coverage, Exam, Examinee, Extent, Holding, Office, Place, Property, Review,
            Role, ScrubRules,
        },
        record::{Engine, Kind, Phase, Record, Stretch},
    },
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Items, Span},
    move_database::{FlowDatabase, FlowTransaction, RawDatabase, RawTransaction},
    tracking::{RawRequest, Request},
};

#[repr(C)]
pub struct RawOffice {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawServer {
    opaque: [u8; 0],
}

#[repr(C)]
struct RawRecord {
    id: Id,
    owner: Id,
    keys: Span,
    kind: i32,
    engine: Engine,
    phase: i32,
}

#[repr(C)]
struct RawExam {
    audit: Id,
    owner: Id,
    keys: Span,
    targets: Items<Id>,
    kind: Kind,
}

#[repr(C)]
struct RawReview {
    released: *mut RawOperation,
    coverage: *mut RawOperation,
}

#[repr(C)]
pub struct RawOrder {
    kind: i32,
    engine: Engine,
    keys: Span,
}

#[repr(C)]
struct RawExtent {
    keys: Span,
    version: i64,
    bytes: i64,
}

#[repr(C)]
struct RawHolding {
    server: Id,
    keys: Items<Span>,
}

type Groups = Items<Items<*mut RawServer>>;
type KeepHoldings = extern "C-unwind" fn(*mut c_void, RawExtent, Items<RawHolding>);

unsafe extern "C-unwind" {
    fn crustacean_office_close(office: *mut RawOffice);
    fn crustacean_office_id(office: *mut RawOffice) -> Id;
    fn crustacean_office_database(office: *mut RawOffice) -> NonNull<RawDatabase>;
    fn crustacean_office_resume(office: *mut RawOffice, lease: Lease) -> *mut RawOperation;
    fn crustacean_office_begin(
        office: *mut RawOffice,
        record: *const RawRecord,
        lease: Lease,
    ) -> *mut RawOperation;
    fn crustacean_office_save(
        office: *mut RawOffice,
        record: *const RawRecord,
        lease: Lease,
        occasion: *const c_char,
    ) -> *mut RawOperation;
    fn crustacean_office_withdraw(office: *mut RawOffice, kind: Kind, id: Id) -> *mut RawOperation;
    fn crustacean_office_prune(office: *mut RawOffice, kind: Kind, latest: Id);
    fn crustacean_office_note(
        office: *mut RawOffice,
        record: *const RawRecord,
    ) -> *mut RawOperation;
    fn crustacean_office_progress(
        office: *mut RawOffice,
        kind: Kind,
        audit: Id,
        keys: Span,
    ) -> *mut RawOperation;
    fn crustacean_office_progress_on(
        office: *mut RawOffice,
        server: Id,
        kind: Kind,
        audit: Id,
        keys: Span,
    ) -> *mut RawOperation;
    fn crustacean_office_coverage(
        office: *mut RawOffice,
        kind: Kind,
        audit: Id,
        keys: Span,
    ) -> *mut RawOperation;
    fn crustacean_office_coverage_on(
        office: *mut RawOffice,
        server: Id,
        kind: Kind,
        audit: Id,
        keys: Span,
    ) -> RawReview;
    fn crustacean_office_servers(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_office_places(office: *mut RawOffice, keys: Span) -> *mut RawOperation;
    fn crustacean_office_is_removed(office: *mut RawOffice, server: Id) -> *mut RawOperation;
    fn crustacean_office_key_servers(
        office: *mut RawOffice,
        transaction: *mut RawTransaction,
        keys: Span,
    ) -> *mut RawOperation;
    fn crustacean_office_server_keys(
        transaction: *mut RawTransaction,
        server: Id,
        keys: Span,
    ) -> *mut RawOperation;
    fn crustacean_examinee_close(server: *mut RawServer);
    fn crustacean_examinee_id(server: *mut RawServer) -> Id;
    fn crustacean_examinee_role(server: *mut RawServer) -> Role;
    fn crustacean_examinee_engine(server: *mut RawServer) -> *mut RawOperation;
    fn crustacean_examinee_examine(
        server: *mut RawServer,
        exam: *const RawExam,
    ) -> *mut RawOperation;
    fn crustacean_id_take(id: u64) -> Id;
    fn crustacean_records_take(
        records: u64,
        context: *mut c_void,
        visit: extern "C-unwind" fn(*mut c_void, RawRecord),
    );
    fn crustacean_servers_take(
        servers: u64,
        context: *mut c_void,
        visit: extern "C-unwind" fn(*mut c_void, *mut RawServer),
    );
    fn crustacean_places_take(
        places: u64,
        context: *mut c_void,
        visit: extern "C-unwind" fn(*mut c_void, Span, Groups),
    );
    fn crustacean_census_take(census: u64, context: *mut c_void, visit: KeepHoldings);
    fn crustacean_property_take(property: u64, context: *mut c_void, visit: KeepHoldings);
    fn crustacean_audit_answer(request: *mut RawRequest, audit: Id, outcome: Outcome);
}

impl From<&Record> for RawRecord {
    fn from(record: &Record) -> Self {
        Self {
            id: record.id,
            owner: record.owner,
            keys: Span::from(&record.keys),
            kind: record.kind as i32,
            engine: record.engine,
            phase: i32::from(record.phase),
        }
    }
}

struct Interface(*mut RawServer);

impl Drop for Interface {
    fn drop(&mut self) {
        unsafe { crustacean_examinee_close(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowServer(Rc<Interface>);

impl FlowServer {
    fn received(raw: *mut RawServer) -> Self {
        Self(Rc::new(Interface(raw)))
    }

    fn raw(&self) -> *mut RawServer {
        self.0.0
    }
}

impl Examinee for FlowServer {
    fn id(&self) -> Id {
        unsafe { crustacean_examinee_id(self.raw()) }
    }

    fn role(&self) -> Role {
        unsafe { crustacean_examinee_role(self.raw()) }
    }
}

struct Holdings {
    extent: Extent,
    holdings: Vec<Holding>,
}

unsafe fn keep<T>(context: *mut c_void, item: T) {
    unsafe { &mut *context.cast::<Vec<T>>() }.push(item);
}

fn kept<T>(take: impl FnOnce(*mut c_void)) -> Vec<T> {
    let mut items: Vec<T> = Vec::new();
    take((&raw mut items).cast());
    items
}

extern "C-unwind" fn keep_record(context: *mut c_void, record: RawRecord) {
    let keys = unsafe { record.keys.to_range() };
    let kept = Kind::try_from(record.kind).map(|kind| Record {
        id: record.id,
        owner: record.owner,
        keys,
        kind,
        engine: record.engine,
        phase: Phase::from(record.phase),
    });
    unsafe { keep(context, kept.map_err(Fault::genuine)) };
}

extern "C-unwind" fn keep_server(context: *mut c_void, server: *mut RawServer) {
    unsafe { keep(context, FlowServer::received(server)) };
}

extern "C-unwind" fn keep_place(context: *mut c_void, keys: Span, groups: Groups) {
    let groups = unsafe { groups.as_slice() }.iter().map(|group| {
        let servers = unsafe { group.as_slice() }.iter().copied();
        servers.map(FlowServer::received).collect()
    });
    let place = Place {
        keys: unsafe { keys.to_range() },
        groups: groups.collect(),
    };
    unsafe { keep(context, place) };
}

extern "C-unwind" fn keep_holdings(
    context: *mut c_void,
    extent: RawExtent,
    holdings: Items<RawHolding>,
) {
    let holdings = unsafe { holdings.as_slice() }.iter().map(|holding| {
        let keys = unsafe { holding.keys.as_slice() }.iter();
        Holding {
            server: holding.server,
            keys: keys.map(|keys| unsafe { keys.to_range() }).collect(),
        }
    });
    let found = Holdings {
        extent: Extent {
            keys: unsafe { extent.keys.to_range() },
            version: Version(extent.version),
            bytes: extent.bytes,
        },
        holdings: holdings.collect(),
    };
    unsafe { keep(context, found) };
}

fn records(operation: *mut RawOperation) -> Operation<Vec<Record>> {
    started(operation)
        .and_then(async |records| {
            let kept: Vec<Result<Record, Fault>> =
                kept(|context| unsafe { crustacean_records_take(records, context, keep_record) });
            kept.into_iter().collect()
        })
        .boxed_local()
}

fn stretches(operation: *mut RawOperation) -> Operation<Vec<Stretch>> {
    records(operation)
        .map_ok(|records| {
            let records = records.into_iter();
            records
                .map(|Record { keys, phase, .. }| Stretch { keys, phase })
                .collect()
        })
        .boxed_local()
}

fn coverage(operation: *mut RawOperation) -> Operation<Coverage> {
    started(operation)
        .map_ok(|complete| match complete {
            0 => Coverage::Partial,
            _ => Coverage::Complete,
        })
        .boxed_local()
}

struct Premises {
    raw: *mut RawOffice,
    host: FlowHost,
    rules: ScrubRules,
    database: FlowDatabase,
    lease: Cell<Lease>,
}

impl Drop for Premises {
    fn drop(&mut self) {
        unsafe { crustacean_office_close(self.raw) };
    }
}

#[derive(Clone)]
pub struct FlowOffice(Rc<Premises>);

impl FlowOffice {
    fn raw(&self) -> *mut RawOffice {
        self.0.raw
    }
}

impl Hosted for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.0.host
    }
}

impl Office for FlowOffice {
    type Database = FlowDatabase;
    type Server = FlowServer;

    fn id(&self) -> Id {
        Id(self.0.host.id)
    }

    fn lease(&self) -> Lease {
        self.0.lease.get()
    }

    fn rules(&self) -> &ScrubRules {
        &self.0.rules
    }

    fn database(&self) -> &FlowDatabase {
        &self.0.database
    }

    fn resume(&self, lease: Lease) -> Operation<Vec<Record>> {
        records(unsafe { crustacean_office_resume(self.raw(), lease) })
    }

    fn begin(&self, record: &Record, lease: Lease) -> Operation<Id> {
        started(unsafe { crustacean_office_begin(self.raw(), &RawRecord::from(record), lease) })
            .map_ok(|id| unsafe { crustacean_id_take(id) })
            .boxed_local()
    }

    fn save(&self, record: &Record, lease: Lease, occasion: &'static CStr) -> Operation<()> {
        let record = RawRecord::from(record);
        finished(unsafe { crustacean_office_save(self.raw(), &record, lease, occasion.as_ptr()) })
    }

    fn withdraw(&self, kind: Kind, id: Id) -> Operation<()> {
        finished(unsafe { crustacean_office_withdraw(self.raw(), kind, id) })
    }

    fn prune(&self, kind: Kind, latest: Id) {
        unsafe { crustacean_office_prune(self.raw(), kind, latest) };
    }

    fn note(&self, record: &Record) -> Operation<()> {
        finished(unsafe { crustacean_office_note(self.raw(), &RawRecord::from(record)) })
    }

    fn progress(&self, record: &Record, keys: &KeyRange) -> Operation<Vec<Stretch>> {
        let (kind, audit, keys) = (record.kind, record.id, Span::from(keys));
        stretches(unsafe { crustacean_office_progress(self.raw(), kind, audit, keys) })
    }

    fn progress_on(&self, server: Id, record: &Record, keys: &KeyRange) -> Operation<Vec<Stretch>> {
        let (kind, audit, keys) = (record.kind, record.id, Span::from(keys));
        stretches(unsafe { crustacean_office_progress_on(self.raw(), server, kind, audit, keys) })
    }

    fn coverage(&self, record: &Record, keys: &KeyRange) -> Operation<Coverage> {
        let (kind, audit, keys) = (record.kind, record.id, Span::from(keys));
        coverage(unsafe { crustacean_office_coverage(self.raw(), kind, audit, keys) })
    }

    fn coverage_on(&self, server: Id, record: &Record, keys: &KeyRange) -> Review {
        let (kind, audit, keys) = (record.kind, record.id, Span::from(keys));
        let review =
            unsafe { crustacean_office_coverage_on(self.raw(), server, kind, audit, keys) };
        Review {
            released: finished(review.released),
            coverage: coverage(review.coverage),
        }
    }

    fn servers(&self) -> Operation<Vec<FlowServer>> {
        started(unsafe { crustacean_office_servers(self.raw()) })
            .map_ok(|servers| {
                kept(|context| unsafe { crustacean_servers_take(servers, context, keep_server) })
            })
            .boxed_local()
    }

    fn places(&self, keys: &KeyRange) -> Operation<Vec<Place<FlowServer>>> {
        started(unsafe { crustacean_office_places(self.raw(), Span::from(keys)) })
            .map_ok(|places| {
                kept(|context| unsafe { crustacean_places_take(places, context, keep_place) })
            })
            .boxed_local()
    }

    fn engine(&self, server: &FlowServer) -> Operation<Result<Engine, Fault>> {
        started(unsafe { crustacean_examinee_engine(server.raw()) })
            .map(|engine| Ok(engine.map(|engine| Engine(engine as i32))))
            .boxed_local()
    }

    fn examine(&self, server: &FlowServer, exam: &Exam) -> Operation<()> {
        let exam = RawExam {
            audit: exam.audit,
            owner: exam.owner,
            keys: Span::from(&exam.keys),
            targets: Items::from(exam.targets.as_slice()),
            kind: exam.kind,
        };
        finished(unsafe { crustacean_examinee_examine(server.raw(), &exam) })
    }

    fn is_removed(&self, server: Id) -> Operation<bool> {
        started(unsafe { crustacean_office_is_removed(self.raw(), server) })
            .map_ok(|removed| removed != 0)
            .boxed_local()
    }

    fn key_servers(&self, transaction: &FlowTransaction, keys: &KeyRange) -> Operation<Census> {
        let (transaction, keys) = (transaction.raw(), Span::from(keys));
        started(unsafe { crustacean_office_key_servers(self.raw(), transaction, keys) })
            .map_ok(|census| {
                let take = |context| unsafe {
                    crustacean_census_take(census, context, keep_holdings);
                };
                let Holdings { extent, holdings } =
                    kept(take).pop().expect("a census has an extent");
                Census { extent, holdings }
            })
            .boxed_local()
    }

    fn server_keys(
        &self,
        transaction: &FlowTransaction,
        server: Id,
        keys: &KeyRange,
    ) -> Operation<Property> {
        let (transaction, keys) = (transaction.raw(), Span::from(keys));
        started(unsafe { crustacean_office_server_keys(transaction, server, keys) })
            .map_ok(|property| {
                let take = |context| unsafe {
                    crustacean_property_take(property, context, keep_holdings);
                };
                let mut found: Holdings = kept(take).pop().expect("a property has an extent");
                Property {
                    extent: found.extent,
                    holding: found.holdings.pop().expect("a property has an owner"),
                }
            })
            .boxed_local()
    }
}

type FlowDesk = Desk<FlowOffice>;

fn reply_to(request: *mut RawRequest) -> Answer {
    let request = Request(request);
    Box::new(move |launched| {
        let outcome = Outcome::from(launched.map(|_| 0));
        let id = launched.unwrap_or(Id::NONE);
        unsafe { crustacean_audit_answer(request.raw(), id, outcome) };
    })
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_desk_open(
    office: *mut RawOffice,
    rules: &ScrubRules,
) -> *const FlowDesk {
    let Id(id) = unsafe { crustacean_office_id(office) };
    Rc::into_raw(Rc::new(Desk::new(FlowOffice(Rc::new(Premises {
        raw: office,
        host: FlowHost { id },
        rules: *rules,
        database: unsafe { FlowDatabase::retained(crustacean_office_database(office)) },
        lease: Cell::default(),
    })))))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_desk_close(desk: *const FlowDesk) {
    drop(unsafe { Rc::from_raw(desk) });
}

#[exported]
pub extern "C-unwind" fn crustacean_desk_hold(desk: &FlowDesk, lease: Lease) {
    desk.office().0.lease.set(lease);
}

#[exported]
pub extern "C-unwind" fn crustacean_desk_claim(desk: &FlowDesk) -> i32 {
    match desk.open() {
        Opening::Closed => 0,
        Opening::Opened => 1,
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_desk_resume(
    desk: &FlowDesk,
    completion: RawCompletion,
) -> u64 {
    completion.run(desk.clone().resume())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_desk_request(
    desk: &FlowDesk,
    order: &RawOrder,
    request: *mut RawRequest,
    completion: RawCompletion,
) -> u64 {
    let answer = reply_to(request);
    let (engine, keys) = (order.engine, unsafe { order.keys.to_range() });
    let desk = desk.clone();
    match Kind::try_from(order.kind) {
        Ok(kind) => completion.run(desk.request(Order { kind, keys, engine }, answer)),
        Err(code) => completion.run(async move {
            answer(Err(Fault::genuine(code)));
            Ok(())
        }),
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_desk_cancel(
    desk: &FlowDesk,
    kind: i32,
    audit: Id,
    request: *mut RawRequest,
    completion: RawCompletion,
) -> u64 {
    let answer = reply_to(request);
    let desk = desk.clone();
    match Kind::try_from(kind) {
        Ok(kind) => completion.run(desk.cancel(kind, audit, answer)),
        Err(code) => completion.run(async move {
            answer(Err(Fault::genuine(code)));
            Ok(())
        }),
    }
}
