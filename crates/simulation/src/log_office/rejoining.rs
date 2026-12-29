use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_log::rejoining::{
    Introduction, Life, Listing, Phase, Primacy, Rejoiner, Roll, rejoin,
};
use crustacean_runtime::host::Operation;

use crate::{
    flow::{RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::flagged,
};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_log_rejoiner_drop(office: *mut RawOffice);
    fn crustacean_log_rejoiner_report_displaced(office: *mut RawOffice);
    fn crustacean_log_rejoiner_longest_lag(office: *mut RawOffice) -> f64;
    fn crustacean_log_rejoiner_stop(office: *mut RawOffice);
    fn crustacean_log_rejoiner_is_terminated(office: *mut RawOffice) -> i32;
    fn crustacean_log_rejoiner_report_rejoining(office: *mut RawOffice);
    fn crustacean_log_rejoiner_introduce(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_log_rejoiner_news(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_log_rejoiner_permission_or_news(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_log_rejoiner_roll(office: *mut RawOffice) -> RawRoll;
    fn crustacean_log_rejoiner_introduction(office: *mut RawOffice) -> i32;
}

#[repr(C)]
struct RawRoll {
    is_primary: i32,
    is_listed: i32,
    phase: i32,
    recruited: u64,
    published: u64,
}

impl From<RawRoll> for Roll {
    fn from(raw: RawRoll) -> Self {
        Self {
            primacy: flagged(raw.is_primary, Primacy::Primary, Primacy::Remote),
            listing: flagged(raw.is_listed, Listing::Listed, Listing::Missing),
            phase: match raw.phase {
                0 => Phase::Uninitialized,
                1 => Phase::Recovering,
                _ => Phase::Recovered,
            },
            recruited: raw.recruited,
            published: raw.published,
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
        unsafe { crustacean_log_rejoiner_drop(self.raw()) };
    }
}

impl Rejoiner for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn report_displaced(&self) {
        unsafe { crustacean_log_rejoiner_report_displaced(self.raw()) };
    }

    fn longest_lag(&self) -> f64 {
        unsafe { crustacean_log_rejoiner_longest_lag(self.raw()) }
    }

    fn stop(&self) {
        unsafe { crustacean_log_rejoiner_stop(self.raw()) };
    }

    fn life(&self) -> Life {
        let answer = unsafe { crustacean_log_rejoiner_is_terminated(self.raw()) };
        flagged(answer, Life::Terminated, Life::Running)
    }

    fn report_rejoining(&self) {
        unsafe { crustacean_log_rejoiner_report_rejoining(self.raw()) };
    }

    fn introduce(&self) -> Operation<()> {
        finished(unsafe { crustacean_log_rejoiner_introduce(self.raw()) })
    }

    fn news(&self) -> Operation<()> {
        finished(unsafe { crustacean_log_rejoiner_news(self.raw()) })
    }

    fn permission_or_news(&self) -> Operation<()> {
        finished(unsafe { crustacean_log_rejoiner_permission_or_news(self.raw()) })
    }

    fn roll(&self) -> Roll {
        unsafe { crustacean_log_rejoiner_roll(self.raw()) }.into()
    }

    fn introduction(&self) -> Introduction {
        match unsafe { crustacean_log_rejoiner_introduction(self.raw()) } {
            0 => Introduction::Premature,
            1 => Introduction::Due,
            _ => Introduction::Made,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_log_rejoiner_hold(
    office: NonNull<RawOffice>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run::<()>(rejoin(FlowOffice { office, host }))
}
