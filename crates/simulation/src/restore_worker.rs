use std::{
    ffi::{CStr, c_char, c_void},
    ptr::NonNull,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::{
    restore::{
        candidate::Candidate,
        controller::Controller,
        duty::Mailbox,
        role::Novelty,
        worker::{Barracks, Offer, Post, WorkerKnobs, WorkerLetter, work},
    },
    uid::Uid,
};
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    database::FlowDatabase,
    file_backup::lossy,
    flow::{Outcome, RawCompletion, RawOperation, Text, started},
    host::FlowHost,
    memory::Items,
    restore::{FlowBatch, FlowSurroundings, RawBatch, RawReply, novelty},
    restore_applier::{FlowApplier, FlowApplierMail},
    restore_controller::{FlowFleet, FlowSampleMail, RawFleet, RawSampleMail},
    restore_loader::{FlowLoader, FlowLoaderMail, FlowLoading},
};

type RawBarracks = c_void;
type RawLetter = c_void;

#[derive(Clone, Copy)]
#[repr(i32)]
#[allow(dead_code)]
enum Topic {
    Heartbeat,
    Recruit,
    Terminate,
}

#[repr(C)]
struct RawCandidate {
    id: Uid,
    database: NonNull<c_void>,
    interface: *mut c_void,
    row_limit: i64,
}

unsafe extern "C-unwind" {
    fn crustacean_restore_explain(code: i32) -> *const c_char;
    fn crustacean_barracks_release(barracks: *mut RawBarracks);
    fn crustacean_barracks_protect(barracks: *const RawBarracks);
    fn crustacean_barracks_candidate(barracks: *const RawBarracks) -> RawCandidate;
    fn crustacean_barracks_expect_leader(barracks: *mut RawBarracks);
    fn crustacean_barracks_recognize(
        barracks: *mut RawBarracks,
        stored: Items<u8>,
        leader: *mut Uid,
    ) -> Outcome;
    fn crustacean_barracks_enlist(barracks: *mut RawBarracks, stored: Items<u8>) -> Outcome;
    fn crustacean_barracks_greet(barracks: *const RawBarracks) -> *mut RawBatch;
    fn crustacean_barracks_command(barracks: *mut RawBarracks) -> *mut RawFleet;
    fn crustacean_barracks_samples(barracks: *const RawBarracks) -> *mut RawSampleMail;
    fn crustacean_barracks_next(barracks: *const RawBarracks) -> *mut RawOperation;
    fn crustacean_barracks_hire_loader(
        barracks: *mut RawBarracks,
        letter: *const RawLetter,
    ) -> *mut c_void;
    fn crustacean_barracks_hire_applier(
        barracks: *mut RawBarracks,
        letter: *const RawLetter,
    ) -> *mut c_void;
    fn crustacean_barracks_accept(
        barracks: *const RawBarracks,
        letter: *const RawLetter,
        novelty: Novelty,
    );
    fn crustacean_worker_letter_topic(letter: *const RawLetter) -> Topic;
    fn crustacean_worker_letter_reply(
        letter: *const RawLetter,
        barracks: *const RawBarracks,
    ) -> RawReply;
    fn crustacean_worker_letter_offer(letter: *const RawLetter) -> Offer;
    fn crustacean_worker_letter_describe(letter: *const RawLetter) -> *mut c_void;
    fn crustacean_worker_letter_drop(letter: *mut RawLetter);
}

fn explain(fault: Fault) -> String {
    let text = unsafe { CStr::from_ptr(crustacean_restore_explain(fault.code.0)) };
    text.to_string_lossy().into_owned()
}

struct Owned(*mut RawBarracks);

impl Drop for Owned {
    fn drop(&mut self) {
        unsafe { crustacean_barracks_release(self.0) };
    }
}

pub struct Letter(*mut RawLetter);

impl Drop for Letter {
    fn drop(&mut self) {
        unsafe { crustacean_worker_letter_drop(self.0) };
    }
}

#[derive(Clone)]
pub struct FlowBarracks {
    barracks: Rc<Owned>,
    id: Uid,
    host: FlowHost,
    database: FlowDatabase,
}

impl FlowBarracks {
    fn raw(&self) -> *mut RawBarracks {
        self.barracks.0
    }

    fn open(&self, letter: u64) -> WorkerLetter<Letter> {
        let letter = Letter(letter as *mut RawLetter);
        match unsafe { crustacean_worker_letter_topic(letter.0) } {
            Topic::Heartbeat => {
                let reply = unsafe { crustacean_worker_letter_reply(letter.0, self.raw()) };
                WorkerLetter::Heartbeat(reply.with_novelty())
            }
            Topic::Recruit => WorkerLetter::Recruit(letter),
            Topic::Terminate => WorkerLetter::Terminate,
        }
    }
}

impl Mailbox for FlowBarracks {
    type Letter = WorkerLetter<Letter>;

    fn next(&self) -> Operation<WorkerLetter<Letter>> {
        let barracks = self.clone();
        started(unsafe { crustacean_barracks_next(self.raw()) })
            .map_ok(move |letter| barracks.open(letter))
            .boxed_local()
    }
}

impl Barracks for FlowBarracks {
    type Host = FlowHost;
    type Database = FlowDatabase;
    type Invitation = Letter;
    type Mail = Self;
    type Loading = FlowLoading;
    type LoaderMail = FlowLoaderMail;
    type Applying = FlowSurroundings;
    type ApplierMail = FlowApplierMail;
    type Fleet = FlowFleet;
    type SampleMail = FlowSampleMail;
    type Greetings = FlowBatch<Novelty>;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn id(&self) -> Uid {
        self.id
    }

    fn protect(&self) {
        unsafe { crustacean_barracks_protect(self.raw()) };
    }

    fn candidate(&self) -> Candidate<FlowHost, FlowDatabase> {
        let raw = unsafe { crustacean_barracks_candidate(self.raw()) };
        Candidate {
            host: self.host.clone(),
            database: self.database.clone(),
            id: raw.id,
            interface: Text::received(raw.interface).to_vec().into(),
            row_limit: raw.row_limit as usize,
            explain,
        }
    }

    fn expect_leader(&self) {
        unsafe { crustacean_barracks_expect_leader(self.raw()) };
    }

    fn recognize(&self, stored: &Bytes) -> Result<Uid, Fault> {
        let mut leader = Uid::default();
        unsafe { crustacean_barracks_recognize(self.raw(), stored.as_ref().into(), &mut leader) }
            .finished()
            .map(|()| leader)
    }

    fn enlist(&self, stored: &Bytes) -> Result<(), Fault> {
        unsafe { crustacean_barracks_enlist(self.raw(), stored.as_ref().into()) }.finished()
    }

    fn greetings(&self) -> FlowBatch<Novelty> {
        FlowBatch::received(unsafe { crustacean_barracks_greet(self.raw()) }, novelty)
    }

    fn command(&self) -> Post<Controller<FlowFleet>, FlowSampleMail> {
        let fleet = unsafe { crustacean_barracks_command(self.raw()) };
        Post {
            role: FlowFleet::commanded(fleet, self.database.clone()),
            mail: FlowSampleMail::received(unsafe { crustacean_barracks_samples(self.raw()) }),
        }
    }

    fn mail(&self) -> Self {
        self.clone()
    }

    fn offer(&self, invitation: &Letter) -> Offer {
        unsafe { crustacean_worker_letter_offer(invitation.0) }
    }

    fn describe(&self, invitation: &Letter) -> String {
        lossy(unsafe { crustacean_worker_letter_describe(invitation.0) })
    }

    fn hire_loader(&self, invitation: &Letter) -> Post<FlowLoader, FlowLoaderMail> {
        let post = unsafe { crustacean_barracks_hire_loader(self.raw(), invitation.0) };
        FlowLoaderMail::hired(post, self.database.clone())
    }

    fn hire_applier(&self, invitation: &Letter) -> Post<FlowApplier, FlowApplierMail> {
        let post = unsafe { crustacean_barracks_hire_applier(self.raw(), invitation.0) };
        FlowApplierMail::hired(post, self.database.clone())
    }

    fn accept(&self, invitation: Letter, novelty: Novelty) {
        unsafe { crustacean_barracks_accept(self.raw(), invitation.0, novelty) };
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_restore_work(
    barracks: *mut c_void,
    id: Uid,
    database: NonNull<c_void>,
    knobs: WorkerKnobs,
    completion: RawCompletion,
) -> u64 {
    let barracks = FlowBarracks {
        barracks: Rc::new(Owned(barracks)),
        id,
        host: FlowHost { id: id.0 },
        database: unsafe { FlowDatabase::retained(database) },
    };
    completion.run(work(barracks, knobs))
}
