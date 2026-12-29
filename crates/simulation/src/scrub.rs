use crustacean_exported::exported;
use std::{cell::Cell, ffi::c_void, ptr::NonNull, rc::Rc};

use crustacean_core::key::KeyRange;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
};
use crustacean_shard_movement::{
    identity::Id,
    lease::Lease,
    scrub::{
        desk::{Answer, Desk, Opening, Order},
        office::{Exam, Examinee, Office, Place, Role, ScrubRules},
        record::{Engine, Kind},
    },
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    host::FlowHost,
    memory::{Items, Span},
    move_database::{FlowDatabase, RawDatabase},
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
struct RawExam {
    audit: Id,
    owner: Id,
    keys: Span,
    targets: Items<Id>,
    kind: Kind,
}

#[repr(C)]
pub struct RawOrder {
    kind: i32,
    engine: Engine,
    keys: Span,
}

type Groups = Items<Items<*mut RawServer>>;

unsafe extern "C-unwind" {
    fn crustacean_office_close(office: *mut RawOffice);
    fn crustacean_office_id(office: *mut RawOffice) -> Id;
    fn crustacean_office_database(office: *mut RawOffice) -> NonNull<RawDatabase>;
    fn crustacean_office_is_enabled(office: *mut RawOffice) -> i32;
    fn crustacean_office_employ(office: *mut RawOffice, work: *mut c_void);
    fn crustacean_random_id() -> Id;
    fn crustacean_office_servers(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_office_places(office: *mut RawOffice, keys: Span) -> *mut RawOperation;
    fn crustacean_examinee_close(server: *mut RawServer);
    fn crustacean_examinee_id(server: *mut RawServer) -> Id;
    fn crustacean_examinee_role(server: *mut RawServer) -> Role;
    fn crustacean_examinee_engine(server: *mut RawServer) -> *mut RawOperation;
    fn crustacean_examinee_examine(
        server: *mut RawServer,
        exam: *const RawExam,
    ) -> *mut RawOperation;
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
    fn crustacean_audit_answer(request: *mut RawRequest, audit: Id, outcome: Outcome);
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

unsafe fn keep<T>(context: *mut c_void, item: T) {
    unsafe { &mut *context.cast::<Vec<T>>() }.push(item);
}

fn kept<T>(take: impl FnOnce(*mut c_void)) -> Vec<T> {
    let mut items: Vec<T> = Vec::new();
    take((&raw mut items).cast());
    items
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

    fn is_enabled(&self) -> bool {
        unsafe { crustacean_office_is_enabled(self.raw()) != 0 }
    }

    fn random_id(&self) -> Id {
        unsafe { crustacean_random_id() }
    }

    fn employ(&self, work: Operation<()>) {
        unsafe { crustacean_office_employ(self.raw(), Box::into_raw(Box::new(work)).cast()) };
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
