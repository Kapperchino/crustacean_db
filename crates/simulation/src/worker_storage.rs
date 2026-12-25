use std::{ffi::c_void, ptr::NonNull};

use crustacean_core::tag::Tag;
use crustacean_exported::exported;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Operation},
};
use crustacean_wire::uid::Uid;
use crustacean_worker::{
    cleaning::{Cleaning, Files, Leftover, Remains, delete},
    engine::Engine,
    recruitment::{Milestone, Neighbor, Recruitment, Request, StorageRequest},
    tenancy::{Enlistment, House, Lodging, Occasion, Premises, RemoteStores, Tenant},
};

use crate::{
    flow::{Loan, Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    log::RawTag,
    memory::{Items, collected, flagged},
    worker::{Name, RawText, RawUid, Texts, owned, required},
};

const HOST: FlowHost = FlowHost { id: [0; 2] };

unsafe extern "C-unwind" {
    fn crustacean_worker_premises_file_name(premises: *mut c_void, name: Texts) -> Outcome;
    fn crustacean_worker_premises_move_in(premises: *mut c_void);
    fn crustacean_worker_premises_move_out(premises: *mut c_void);
    fn crustacean_worker_premises_enlist_cleaner(premises: *mut c_void) -> usize;
    fn crustacean_worker_premises_expect_reopening(premises: *mut c_void);
    fn crustacean_worker_premises_reopen(premises: *mut c_void, own_process: i32) -> Outcome;
    fn crustacean_worker_premises_restart(premises: *mut c_void) -> Outcome;
    fn crustacean_worker_premises_destroy(premises: *mut c_void);
    fn crustacean_worker_remains_ask(remains: *mut c_void) -> *mut RawOperation;
    fn crustacean_worker_remains_present(remains: *mut c_void) -> i32;
    fn crustacean_worker_remains_delete(remains: *mut c_void) -> *mut RawOperation;
    fn crustacean_worker_remains_strike_off(remains: *mut c_void);
    fn crustacean_worker_remains_destroy(remains: *mut c_void);
    fn crustacean_worker_leftover_initialize(leftover: *mut c_void) -> Outcome;
    fn crustacean_worker_leftover_dispose(leftover: *mut c_void);
    fn crustacean_worker_leftover_destroy(leftover: *mut c_void);
}

fn started(outcome: Outcome) -> Result<Operation<()>, Fault> {
    outcome
        .result()
        .map(|operation| finished(operation as *mut RawOperation))
}

fn remote_stores(allowed: i32) -> RemoteStores {
    flagged(allowed, RemoteStores::Allowed, RemoteStores::Forbidden)
}

fn engine(code: u32) -> Engine {
    required(Engine::recognized(&HOST, code))
}

struct FlowPremises(NonNull<c_void>);

impl Drop for FlowPremises {
    fn drop(&mut self) {
        unsafe { crustacean_worker_premises_destroy(self.0.as_ptr()) };
    }
}

impl Premises for FlowPremises {
    fn file_name(&self) -> Result<String, Fault> {
        let mut outcome = Outcome::NONE;
        let found: Vec<Name> = collected(|name| {
            outcome = unsafe { crustacean_worker_premises_file_name(self.0.as_ptr(), name) };
        });
        outcome.finished()?;
        Ok(found.into_iter().map(|Name(name)| name).collect())
    }

    fn move_in(&self) {
        unsafe { crustacean_worker_premises_move_in(self.0.as_ptr()) };
    }

    fn move_out(&self) {
        unsafe { crustacean_worker_premises_move_out(self.0.as_ptr()) };
    }

    fn enlist_cleaner(&self) -> Enlistment {
        match unsafe { crustacean_worker_premises_enlist_cleaner(self.0.as_ptr()) } {
            0 => Enlistment::Known,
            cleaners => Enlistment::Added { cleaners },
        }
    }

    fn expect_reopening(&self) {
        unsafe { crustacean_worker_premises_expect_reopening(self.0.as_ptr()) };
    }

    fn reopen(&self, lodging: Lodging) -> Result<(), Fault> {
        let own_process = i32::from(lodging == Lodging::OwnProcess);
        unsafe { crustacean_worker_premises_reopen(self.0.as_ptr(), own_process) }.finished()
    }

    fn restart(&self) -> Result<Operation<()>, Fault> {
        started(unsafe { crustacean_worker_premises_restart(self.0.as_ptr()) })
    }
}

#[repr(C)]
pub struct RawTenant {
    id: RawUid,
    file: RawText,
    engine: u32,
    remote_stores: i32,
    reboot_delay: f64,
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_keep_storage(
    premises: NonNull<c_void>,
    raw: &RawTenant,
    work: *mut RawOperation,
    completion: RawCompletion,
) -> u64 {
    let house = House {
        premises: FlowPremises(premises),
        remote: remote_stores(raw.remote_stores),
        reboot_delay: raw.reboot_delay,
    };
    let tenant = Tenant {
        id: raw.id.into(),
        file: owned(&raw.file),
        engine: engine(raw.engine),
    };
    completion.run(house.keep(HOST, tenant, finished(work)))
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_starts_apart(remote: i32, code: u32) -> i32 {
    let lodging = Lodging::chosen(&HOST, remote_stores(remote), engine(code), Occasion::Start);
    i32::from(lodging == Lodging::OwnProcess)
}

struct FlowRemains(NonNull<c_void>);

impl Drop for FlowRemains {
    fn drop(&mut self) {
        unsafe { crustacean_worker_remains_destroy(self.0.as_ptr()) };
    }
}

impl Remains for FlowRemains {
    fn ask_about_server(&self) -> Option<Operation<()>> {
        let question = unsafe { crustacean_worker_remains_ask(self.0.as_ptr()) };
        NonNull::new(question).map(|question| finished(question.as_ptr()))
    }

    fn files(&self) -> Files {
        let present = unsafe { crustacean_worker_remains_present(self.0.as_ptr()) };
        flagged(present, Files::Present, Files::Missing)
    }

    fn delete(&self) -> Operation<()> {
        finished(unsafe { crustacean_worker_remains_delete(self.0.as_ptr()) })
    }

    fn strike_off(&self) {
        unsafe { crustacean_worker_remains_strike_off(self.0.as_ptr()) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_clean(
    remains: NonNull<c_void>,
    id: RawUid,
    file: RawText,
    most_retries: i32,
    interval: f64,
    completion: RawCompletion,
) -> u64 {
    let cleaning = Cleaning {
        host: HOST,
        remains: FlowRemains(remains),
        id: id.into(),
        file: owned(&file),
        most_retries: i64::from(most_retries),
        interval,
    };
    completion.run(cleaning.run())
}

struct FlowLeftover(NonNull<c_void>);

impl Drop for FlowLeftover {
    fn drop(&mut self) {
        unsafe { crustacean_worker_leftover_destroy(self.0.as_ptr()) };
    }
}

impl Leftover for FlowLeftover {
    fn initialize(&self) -> Result<Operation<()>, Fault> {
        started(unsafe { crustacean_worker_leftover_initialize(self.0.as_ptr()) })
    }

    fn dispose(&self) {
        unsafe { crustacean_worker_leftover_dispose(self.0.as_ptr()) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_delete_store(
    leftover: NonNull<c_void>,
    id: RawUid,
    file: RawText,
    completion: RawCompletion,
) -> u64 {
    let leftover = FlowLeftover(leftover);
    completion.run(delete(HOST, id.into(), owned(&file), leftover))
}

#[repr(C)]
pub struct RawNeighbor {
    id: RawUid,
    engine: u32,
}

impl From<&RawNeighbor> for Neighbor {
    fn from(raw: &RawNeighbor) -> Self {
        Self {
            id: raw.id.into(),
            engine: engine(raw.engine),
        }
    }
}

#[repr(C)]
pub struct RawStorageRequest {
    id: RawUid,
    server: RawUid,
    worker: RawUid,
    engine: u32,
}

impl From<&RawStorageRequest> for StorageRequest {
    fn from(raw: &RawStorageRequest) -> Self {
        Self {
            id: raw.id.into(),
            server: raw.server.into(),
            worker: raw.worker.into(),
            engine: engine(raw.engine),
        }
    }
}

struct Notice(Event);

impl Drop for Notice {
    fn drop(&mut self) {
        HOST.report(self.0.clone());
    }
}

#[repr(C)]
pub struct RawConsidered {
    notice: *mut c_void,
    recruitment: Recruitment,
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_consider_storage(
    raw: &RawStorageRequest,
    seed: RawTag,
    partner: Option<&RawUid>,
    repeated: i32,
    running: Items<RawNeighbor>,
) -> RawConsidered {
    let request = StorageRequest::from(raw);
    let seed = Some(Tag::from(seed)).filter(|seed| *seed != Tag::INVALID);
    let partner = partner.map(|partner| Uid::from(*partner));
    let running = unsafe { running.as_slice() };
    let running: Vec<Neighbor> = running.iter().map(Neighbor::from).collect();
    let notice = Notice(request.received(seed, partner, &running));
    let age = flagged(repeated, Request::Repeated, Request::New);
    RawConsidered {
        recruitment: request.decided(&HOST, age, seed, &running),
        notice: Loan::lend(notice),
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_storage_started(raw: &RawStorageRequest) {
    HOST.report(StorageRequest::from(raw).reached(Milestone::RoleStarted));
}

#[exported]
pub extern "C-unwind" fn crustacean_worker_storage_opened(raw: &RawStorageRequest) {
    HOST.report(StorageRequest::from(raw).reached(Milestone::StoreOpened));
}
