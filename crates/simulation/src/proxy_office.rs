use std::ptr::NonNull;

use crustacean_commit_proxy::office::{
    BatchRule, Call, Era, Listing, Load, MemoryRule, Pipeline, ProxyOffice, Readiness, Roll,
    hold_office,
};
use crustacean_exported::exported;
use crustacean_runtime::event::Severity;
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::level,
    memory::flagged,
};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_proxy_office_drop(office: *mut RawOffice);
    fn crustacean_proxy_office_enter(office: *mut RawOffice);
    fn crustacean_proxy_office_leave(office: *mut RawOffice);
    fn crustacean_proxy_office_is_ready(office: *mut RawOffice) -> i32;
    fn crustacean_proxy_office_own_news(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_proxy_office_open(office: *mut RawOffice) -> Outcome;
    fn crustacean_proxy_office_recovered(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_proxy_office_begin_batching(office: *mut RawOffice);
    fn crustacean_proxy_office_listen(office: *mut RawOffice, call: Call) -> *mut RawOperation;
    fn crustacean_proxy_office_follow_news(office: *mut RawOffice);
    fn crustacean_proxy_office_adopt_log_system(office: *mut RawOffice) -> Outcome;
    fn crustacean_proxy_office_adopt_latency_bands(office: *mut RawOffice);
    fn crustacean_proxy_office_is_filled(office: *mut RawOffice) -> i32;
    fn crustacean_proxy_office_is_idle(office: *mut RawOffice) -> i32;
    fn crustacean_proxy_office_commit(office: *mut RawOffice);
    fn crustacean_proxy_office_skip_batch(office: *mut RawOffice);
    fn crustacean_proxy_office_take_snapshot(office: *mut RawOffice);
    fn crustacean_proxy_office_check_exclusion(office: *mut RawOffice);
    fn crustacean_proxy_office_receive_state(office: *mut RawOffice);
    fn crustacean_proxy_office_adopt_news(office: *mut RawOffice);
    fn crustacean_proxy_office_news(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_proxy_office_era(office: *mut RawOffice) -> i32;
    fn crustacean_proxy_office_roll(office: *mut RawOffice) -> RawRoll;
    fn crustacean_proxy_office_report_end(office: *mut RawOffice, severity: i32, fault: Outcome);
}

#[repr(C)]
struct RawRoll {
    is_listed: i32,
    recruited: u64,
    published: u64,
    known: u64,
}

impl From<RawRoll> for Roll {
    fn from(raw: RawRoll) -> Self {
        Self {
            listing: flagged(raw.is_listed, Listing::Listed, Listing::Missing),
            recruited: raw.recruited,
            published: raw.published,
            known: raw.known,
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_memory_limit(rule: MemoryRule) -> i64 {
    rule.limit()
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_batch_bytes(rule: BatchRule, proxies: usize) -> i32 {
    rule.bytes(proxies)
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
        unsafe { crustacean_proxy_office_drop(self.raw()) };
    }
}

impl ProxyOffice for FlowOffice {
    fn enter(&self) {
        unsafe { crustacean_proxy_office_enter(self.raw()) };
    }

    fn leave(&self) {
        unsafe { crustacean_proxy_office_leave(self.raw()) };
    }

    fn readiness(&self) -> Readiness {
        let answer = unsafe { crustacean_proxy_office_is_ready(self.raw()) };
        flagged(answer, Readiness::Ready, Readiness::Waiting)
    }

    fn own_news(&self) -> Operation<()> {
        finished(unsafe { crustacean_proxy_office_own_news(self.raw()) })
    }

    fn open(&self) -> Result<(), Fault> {
        unsafe { crustacean_proxy_office_open(self.raw()) }.finished()
    }

    fn recovered(&self) -> Operation<()> {
        finished(unsafe { crustacean_proxy_office_recovered(self.raw()) })
    }

    fn begin_batching(&self) {
        unsafe { crustacean_proxy_office_begin_batching(self.raw()) };
    }

    fn listen(&self, call: Call) -> Operation<()> {
        finished(unsafe { crustacean_proxy_office_listen(self.raw(), call) })
    }

    fn follow_news(&self) {
        unsafe { crustacean_proxy_office_follow_news(self.raw()) };
    }

    fn adopt_log_system(&self) -> Result<(), Fault> {
        unsafe { crustacean_proxy_office_adopt_log_system(self.raw()) }.finished()
    }

    fn adopt_latency_bands(&self) {
        unsafe { crustacean_proxy_office_adopt_latency_bands(self.raw()) };
    }

    fn load(&self) -> Load {
        let answer = unsafe { crustacean_proxy_office_is_filled(self.raw()) };
        flagged(answer, Load::Filled, Load::Empty)
    }

    fn pipeline(&self) -> Pipeline {
        let answer = unsafe { crustacean_proxy_office_is_idle(self.raw()) };
        flagged(answer, Pipeline::Idle, Pipeline::Committing)
    }

    fn commit(&self) {
        unsafe { crustacean_proxy_office_commit(self.raw()) };
    }

    fn skip_batch(&self) {
        unsafe { crustacean_proxy_office_skip_batch(self.raw()) };
    }

    fn take_snapshot(&self) {
        unsafe { crustacean_proxy_office_take_snapshot(self.raw()) };
    }

    fn check_exclusion(&self) {
        unsafe { crustacean_proxy_office_check_exclusion(self.raw()) };
    }

    fn receive_state(&self) {
        unsafe { crustacean_proxy_office_receive_state(self.raw()) };
    }

    fn adopt_news(&self) {
        unsafe { crustacean_proxy_office_adopt_news(self.raw()) };
    }

    fn news(&self) -> Operation<()> {
        finished(unsafe { crustacean_proxy_office_news(self.raw()) })
    }

    fn era(&self) -> Era {
        match unsafe { crustacean_proxy_office_era(self.raw()) } {
            0 => Era::Foreign,
            1 => Era::Recovering,
            _ => Era::Accepting,
        }
    }

    fn roll(&self) -> Roll {
        unsafe { crustacean_proxy_office_roll(self.raw()) }.into()
    }

    fn report_end(&self, severity: Severity, fault: &Fault) {
        let fault = Outcome::from(*fault);
        unsafe { crustacean_proxy_office_report_end(self.raw(), level(severity), fault) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_proxy_office_hold(
    office: NonNull<RawOffice>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(hold_office(FlowOffice { office }))
}
