use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_grv_proxy::{
    health::{Depth, HealthDesk, report_health},
    office::{Call, ProxyOffice, Readiness, hold_office},
    tenure::{Listing, Standing},
};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, TryFutureExt};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished, started},
    memory::flagged,
};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_grv_office_drop(office: *mut RawOffice);
    fn crustacean_grv_office_enter(office: *mut RawOffice);
    fn crustacean_grv_office_leave(office: *mut RawOffice);
    fn crustacean_grv_office_is_ready(office: *mut RawOffice) -> i32;
    fn crustacean_grv_office_news(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_grv_office_open(office: *mut RawOffice) -> Outcome;
    fn crustacean_grv_office_listen(office: *mut RawOffice, call: Call) -> *mut RawOperation;
    fn crustacean_grv_office_adopt_news(office: *mut RawOffice) -> Outcome;
    fn crustacean_grv_office_report_end(office: *mut RawOffice, fault: Outcome);
    fn crustacean_grv_office_enrolment(office: *mut RawOffice) -> RawEnrolment;
    fn crustacean_grv_health_drop(desk: *mut RawHealthDesk);
    fn crustacean_grv_health_request(desk: *mut RawHealthDesk) -> *mut RawOperation;
    fn crustacean_grv_health_reply(desk: *mut RawHealthDesk, detailed: i32);
}

#[repr(C)]
struct RawEnrolment {
    recruited: u64,
    published: u64,
    listed: i32,
}

#[repr(C)]
pub struct RawHealthDesk {
    _opaque: [u8; 0],
}

struct FlowHealthDesk(NonNull<RawHealthDesk>);

impl Drop for FlowHealthDesk {
    fn drop(&mut self) {
        unsafe { crustacean_grv_health_drop(self.0.as_ptr()) };
    }
}

impl HealthDesk for FlowHealthDesk {
    fn request(&self) -> Operation<Depth> {
        started(unsafe { crustacean_grv_health_request(self.0.as_ptr()) })
            .map_ok(|detailed| flagged(detailed as i32, Depth::Detailed, Depth::Summary))
            .boxed_local()
    }

    fn reply(&self, depth: Depth) {
        let detailed = i32::from(depth == Depth::Detailed);
        unsafe { crustacean_grv_health_reply(self.0.as_ptr(), detailed) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_grv_health_report(
    desk: NonNull<RawHealthDesk>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(report_health(FlowHealthDesk(desk)).map_ok(|never| match never {}))
}

struct FlowOffice {
    office: NonNull<RawOffice>,
}

impl FlowOffice {
    fn raw(&self) -> *mut RawOffice {
        self.office.as_ptr()
    }
}

impl Drop for FlowOffice {
    fn drop(&mut self) {
        unsafe { crustacean_grv_office_drop(self.raw()) };
    }
}

impl ProxyOffice for FlowOffice {
    fn enter(&self) {
        unsafe { crustacean_grv_office_enter(self.raw()) };
    }

    fn leave(&self) {
        unsafe { crustacean_grv_office_leave(self.raw()) };
    }

    fn readiness(&self) -> Readiness {
        let answer = unsafe { crustacean_grv_office_is_ready(self.raw()) };
        flagged(answer, Readiness::Ready, Readiness::Waiting)
    }

    fn news(&self) -> Operation<()> {
        finished(unsafe { crustacean_grv_office_news(self.raw()) })
    }

    fn open(&self) -> Result<(), Fault> {
        unsafe { crustacean_grv_office_open(self.raw()) }.finished()
    }

    fn listen(&self, call: Call) -> Operation<()> {
        finished(unsafe { crustacean_grv_office_listen(self.raw(), call) })
    }

    fn adopt_news(&self) -> Result<(), Fault> {
        unsafe { crustacean_grv_office_adopt_news(self.raw()) }.finished()
    }

    fn report_end(&self, fault: &Fault) {
        unsafe { crustacean_grv_office_report_end(self.raw(), Outcome::from(*fault)) };
    }

    fn standing(&self) -> Standing {
        let enrolment = unsafe { crustacean_grv_office_enrolment(self.raw()) };
        let listing = flagged(enrolment.listed, Listing::Listed, Listing::Missing);
        Standing::of(enrolment.recruited, enrolment.published, listing)
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_grv_office_hold(
    office: NonNull<RawOffice>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(hold_office(FlowOffice { office }))
}
