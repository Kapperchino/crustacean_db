use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::host::Operation;
use crustacean_worker::leadership::{Delay, Leader, News, Patience, Substitute, stand_when_needed};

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
    fn crustacean_substitute_drop(office: *mut RawOffice);
    fn crustacean_substitute_has_leader(office: *mut RawOffice) -> i32;
    fn crustacean_substitute_is_limited(office: *mut RawOffice) -> i32;
    fn crustacean_substitute_be_patient(office: *mut RawOffice);
    fn crustacean_substitute_lose_patience_in(office: *mut RawOffice, seconds: f64);
    fn crustacean_substitute_listen(office: *mut RawOffice, news: News) -> *mut RawOperation;
    fn crustacean_substitute_stop_watching(office: *mut RawOffice);
    fn crustacean_substitute_stand(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_substitute_delay(office: *mut RawOffice) -> Delay;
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
        unsafe { crustacean_substitute_drop(self.raw()) };
    }
}

impl Substitute for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn leader(&self) -> Leader {
        let answer = unsafe { crustacean_substitute_has_leader(self.raw()) };
        flagged(answer, Leader::Reachable, Leader::Missing)
    }

    fn patience(&self) -> Patience {
        let answer = unsafe { crustacean_substitute_is_limited(self.raw()) };
        flagged(answer, Patience::Limited, Patience::Unlimited)
    }

    fn be_patient(&self) {
        unsafe { crustacean_substitute_be_patient(self.raw()) };
    }

    fn lose_patience_in(&self, seconds: f64) {
        unsafe { crustacean_substitute_lose_patience_in(self.raw(), seconds) };
    }

    fn listen(&self, news: News) -> Operation<()> {
        finished(unsafe { crustacean_substitute_listen(self.raw(), news) })
    }

    fn stop_watching(&self) {
        unsafe { crustacean_substitute_stop_watching(self.raw()) };
    }

    fn stand(&self) -> Operation<()> {
        finished(unsafe { crustacean_substitute_stand(self.raw()) })
    }

    fn delay(&self) -> Delay {
        unsafe { crustacean_substitute_delay(self.raw()) }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_substitute_hold(
    office: NonNull<RawOffice>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run::<()>(stand_when_needed(FlowOffice { office, host }))
}
