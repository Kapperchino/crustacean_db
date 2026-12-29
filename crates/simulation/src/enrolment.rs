use std::ptr::NonNull;

use crustacean_cluster_controller::{
    enrolment::{
        Allegiance, Application, ClusterId, DatabaseInfo, EnrolmentDesk, Greeting, Purpose, enrol,
    },
    registration::Arrival,
    singletons::Office,
};
use crustacean_exported::exported;
use crustacean_runtime::host::Operation;

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    memory::flagged,
    recruitment::place,
    registration::{RawArrival, RawRecord},
};

#[repr(C)]
pub struct RawDesk {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawAllegiance {
    worker: [u64; 2],
    cluster: [u64; 2],
    is_worker_known: i32,
    is_cluster_known: i32,
    is_tester: i32,
}

#[repr(C)]
struct RawKnown {
    record: RawRecord,
    known: RawRecord,
    is_known: i32,
}

#[repr(C)]
struct RawApplicant {
    arrival: RawArrival,
    is_standing: i32,
}

unsafe extern "C-unwind" {
    fn crustacean_enrolment_drop(desk: *mut RawDesk);
    fn crustacean_enrolment_find_coordinators(desk: *mut RawDesk) -> *mut RawOperation;
    fn crustacean_enrolment_allegiance(desk: *mut RawDesk) -> RawAllegiance;
    fn crustacean_enrolment_refuse(desk: *mut RawDesk);
    fn crustacean_enrolment_application(desk: *mut RawDesk) -> RawKnown;
    fn crustacean_enrolment_note_peers(desk: *mut RawDesk);
    fn crustacean_enrolment_greet(desk: *mut RawDesk, greeting: Greeting);
    fn crustacean_enrolment_await_recruits(desk: *mut RawDesk);
    fn crustacean_enrolment_appraise(desk: *mut RawDesk);
    fn crustacean_enrolment_note_exclusion(desk: *mut RawDesk);
    fn crustacean_enrolment_enter(desk: *mut RawDesk);
    fn crustacean_enrolment_renew(desk: *mut RawDesk);
    fn crustacean_enrolment_replace_interface(desk: *mut RawDesk);
    fn crustacean_enrolment_follow_knobs(desk: *mut RawDesk);
    fn crustacean_enrolment_wants_database_info(desk: *mut RawDesk) -> i32;
    fn crustacean_enrolment_publish(desk: *mut RawDesk);
    fn crustacean_enrolment_review(desk: *mut RawDesk);
    fn crustacean_enrolment_arrival(desk: *mut RawDesk, office: i32) -> RawApplicant;
    fn crustacean_enrolment_turn_away(desk: *mut RawDesk, office: i32);
    fn crustacean_enrolment_announce(desk: *mut RawDesk, office: i32);
    fn crustacean_enrolment_dismiss(desk: *mut RawDesk, office: i32);
    fn crustacean_enrolment_seat(desk: *mut RawDesk, office: i32);
    fn crustacean_enrolment_tell(desk: *mut RawDesk);
}

struct FlowDesk(NonNull<RawDesk>);

impl Drop for FlowDesk {
    fn drop(&mut self) {
        unsafe { crustacean_enrolment_drop(self.0.as_ptr()) };
    }
}

impl EnrolmentDesk for FlowDesk {
    fn find_coordinators(&self) -> Operation<()> {
        finished(unsafe { crustacean_enrolment_find_coordinators(self.0.as_ptr()) })
    }

    fn allegiance(&self) -> Allegiance {
        let raw = unsafe { crustacean_enrolment_allegiance(self.0.as_ptr()) };
        Allegiance {
            worker: flagged(raw.is_worker_known, Some(ClusterId(raw.worker)), None),
            cluster: flagged(raw.is_cluster_known, Some(ClusterId(raw.cluster)), None),
            purpose: flagged(raw.is_tester, Purpose::Testing, Purpose::Service),
        }
    }

    fn refuse(&self) {
        unsafe { crustacean_enrolment_refuse(self.0.as_ptr()) };
    }

    fn application(&self) -> Application {
        let raw = unsafe { crustacean_enrolment_application(self.0.as_ptr()) };
        Application {
            record: raw.record.into(),
            known: flagged(raw.is_known, Some(raw.known.into()), None),
        }
    }

    fn note_incompatible_peers(&self) {
        unsafe { crustacean_enrolment_note_peers(self.0.as_ptr()) };
    }

    fn greet(&self, greeting: Greeting) {
        unsafe { crustacean_enrolment_greet(self.0.as_ptr(), greeting) };
    }

    fn await_better_recruits(&self) {
        unsafe { crustacean_enrolment_await_recruits(self.0.as_ptr()) };
    }

    fn appraise(&self) {
        unsafe { crustacean_enrolment_appraise(self.0.as_ptr()) };
    }

    fn note_exclusion(&self) {
        unsafe { crustacean_enrolment_note_exclusion(self.0.as_ptr()) };
    }

    fn enter(&self) {
        unsafe { crustacean_enrolment_enter(self.0.as_ptr()) };
    }

    fn renew(&self) {
        unsafe { crustacean_enrolment_renew(self.0.as_ptr()) };
    }

    fn replace_interface(&self) {
        unsafe { crustacean_enrolment_replace_interface(self.0.as_ptr()) };
    }

    fn follow_knobs(&self) {
        unsafe { crustacean_enrolment_follow_knobs(self.0.as_ptr()) };
    }

    fn database_info(&self) -> DatabaseInfo {
        let is_wanted = unsafe { crustacean_enrolment_wants_database_info(self.0.as_ptr()) };
        flagged(is_wanted, DatabaseInfo::Wanted, DatabaseInfo::Held)
    }

    fn publish_database_info(&self) {
        unsafe { crustacean_enrolment_publish(self.0.as_ptr()) };
    }

    fn review_requests(&self) {
        unsafe { crustacean_enrolment_review(self.0.as_ptr()) };
    }

    fn arrival(&self, office: Office) -> Option<Arrival> {
        let raw = unsafe { crustacean_enrolment_arrival(self.0.as_ptr(), place(office)) };
        flagged(raw.is_standing, Some((&raw.arrival).into()), None)
    }

    fn turn_away(&self, office: Office) {
        unsafe { crustacean_enrolment_turn_away(self.0.as_ptr(), place(office)) };
    }

    fn announce(&self, office: Office) {
        unsafe { crustacean_enrolment_announce(self.0.as_ptr(), place(office)) };
    }

    fn dismiss_incumbent(&self, office: Office) {
        unsafe { crustacean_enrolment_dismiss(self.0.as_ptr(), place(office)) };
    }

    fn seat(&self, office: Office) {
        unsafe { crustacean_enrolment_seat(self.0.as_ptr(), place(office)) };
    }

    fn tell_appraisal(&self) {
        unsafe { crustacean_enrolment_tell(self.0.as_ptr()) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_enrolment_hold(
    desk: NonNull<RawDesk>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(enrol(FlowDesk(desk)))
}
