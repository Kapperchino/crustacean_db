use std::ptr::NonNull;

use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_log::{
    recruit::{Commission, Completion, Inheritance, LogRecruit, Origin, Place, Route, recruit},
    rejoining::Primacy,
    service::Reach,
};
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::flagged,
};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_log_recruit_drop(office: *mut RawOffice);
    fn crustacean_log_recruit_begin(office: *mut RawOffice);
    fn crustacean_log_recruit_is_inherited(office: *mut RawOffice) -> i32;
    fn crustacean_log_recruit_check_removal(office: *mut RawOffice) -> Outcome;
    fn crustacean_log_recruit_inherit(office: *mut RawOffice);
    fn crustacean_log_recruit_found(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_log_recruit_report_recovery(office: *mut RawOffice);
    fn crustacean_log_recruit_is_complete(office: *mut RawOffice) -> i32;
    fn crustacean_log_recruit_follow_log_system(office: *mut RawOffice);
    fn crustacean_log_recruit_open(office: *mut RawOffice);
    fn crustacean_log_recruit_demand_health_checks(office: *mut RawOffice);
    fn crustacean_log_recruit_release_health_checks(office: *mut RawOffice);
    fn crustacean_log_recruit_pull(office: *mut RawOffice, route: Route) -> *mut RawOperation;
    fn crustacean_log_recruit_adopt_recovery_version(office: *mut RawOffice);
    fn crustacean_log_recruit_catch_up(office: *mut RawOffice);
    fn crustacean_log_recruit_answer_recovery(office: *mut RawOffice);
    fn crustacean_log_recruit_complete(office: *mut RawOffice);
    fn crustacean_log_recruit_duty(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_log_recruit_refuse(office: *mut RawOffice);
    fn crustacean_log_recruit_accept(office: *mut RawOffice);
    fn crustacean_log_recruit_remove(office: *mut RawOffice) -> Outcome;
    fn crustacean_log_recruit_serve(office: *mut RawOffice, reach: Reach) -> *mut RawOperation;
    fn crustacean_log_recruit_inheritance(office: *mut RawOffice) -> RawInheritance;
}

#[repr(C)]
struct RawInheritance {
    is_primary: i32,
    is_satellite: i32,
    is_stopped: i32,
    source_routers: usize,
    wanted_tags: usize,
    unrecovered_before: i64,
    recover_at: i64,
    known_committed: i64,
}

impl From<RawInheritance> for Inheritance {
    fn from(raw: RawInheritance) -> Self {
        Self {
            primacy: flagged(raw.is_primary, Primacy::Primary, Primacy::Remote),
            place: flagged(raw.is_satellite, Place::Satellite, Place::Region),
            commission: flagged(raw.is_stopped, Commission::Stopped, Commission::Open),
            source_routers: raw.source_routers,
            wanted_tags: raw.wanted_tags,
            unrecovered_before: Version(raw.unrecovered_before),
            recover_at: Version(raw.recover_at),
            known_committed: Version(raw.known_committed),
        }
    }
}

struct FlowOffice {
    office: NonNull<RawOffice>,
    host: FlowHost,
}

impl FlowOffice {
    fn raw(&self) -> *mut RawOffice {
        self.office.as_ptr()
    }
}

impl Drop for FlowOffice {
    fn drop(&mut self) {
        unsafe { crustacean_log_recruit_drop(self.raw()) };
    }
}

impl LogRecruit for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn begin(&self) {
        unsafe { crustacean_log_recruit_begin(self.raw()) };
    }

    fn origin(&self) -> Origin {
        let answer = unsafe { crustacean_log_recruit_is_inherited(self.raw()) };
        flagged(answer, Origin::Inherited, Origin::Founded)
    }

    fn check_removal(&self) -> Result<(), Fault> {
        unsafe { crustacean_log_recruit_check_removal(self.raw()) }.finished()
    }

    fn inherit(&self) {
        unsafe { crustacean_log_recruit_inherit(self.raw()) };
    }

    fn found(&self) -> Operation<()> {
        finished(unsafe { crustacean_log_recruit_found(self.raw()) })
    }

    fn report_recovery(&self) {
        unsafe { crustacean_log_recruit_report_recovery(self.raw()) };
    }

    fn completion(&self) -> Completion {
        let answer = unsafe { crustacean_log_recruit_is_complete(self.raw()) };
        flagged(answer, Completion::Announced, Completion::Awaited)
    }

    fn follow_log_system(&self) {
        unsafe { crustacean_log_recruit_follow_log_system(self.raw()) };
    }

    fn open(&self) {
        unsafe { crustacean_log_recruit_open(self.raw()) };
    }

    fn demand_health_checks(&self) {
        unsafe { crustacean_log_recruit_demand_health_checks(self.raw()) };
    }

    fn release_health_checks(&self) {
        unsafe { crustacean_log_recruit_release_health_checks(self.raw()) };
    }

    fn pull(&self, route: Route) -> Operation<()> {
        finished(unsafe { crustacean_log_recruit_pull(self.raw(), route) })
    }

    fn adopt_recovery_version(&self) {
        unsafe { crustacean_log_recruit_adopt_recovery_version(self.raw()) };
    }

    fn catch_up(&self) {
        unsafe { crustacean_log_recruit_catch_up(self.raw()) };
    }

    fn answer_recovery(&self) {
        unsafe { crustacean_log_recruit_answer_recovery(self.raw()) };
    }

    fn complete(&self) {
        unsafe { crustacean_log_recruit_complete(self.raw()) };
    }

    fn duty(&self) -> Operation<()> {
        finished(unsafe { crustacean_log_recruit_duty(self.raw()) })
    }

    fn refuse(&self) {
        unsafe { crustacean_log_recruit_refuse(self.raw()) };
    }

    fn accept(&self) {
        unsafe { crustacean_log_recruit_accept(self.raw()) };
    }

    fn remove(&self) -> Result<(), Fault> {
        unsafe { crustacean_log_recruit_remove(self.raw()) }.finished()
    }

    fn serve(&self, reach: Reach) -> Operation<()> {
        finished(unsafe { crustacean_log_recruit_serve(self.raw(), reach) })
    }

    fn inheritance(&self) -> Inheritance {
        unsafe { crustacean_log_recruit_inheritance(self.raw()) }.into()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_log_recruit_hold(
    office: NonNull<RawOffice>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run::<()>(recruit(FlowOffice { office, host }))
}
