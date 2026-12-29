use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_runtime::host::Operation;
use crustacean_worker::leadership::{Answer, Contact, Coordinators, Record, follow_leader};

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
    fn crustacean_leader_watch_drop(office: *mut RawOffice);
    fn crustacean_leader_watch_ask(office: *mut RawOffice, coordinator: usize)
    -> *mut RawOperation;
    fn crustacean_leader_watch_follow(office: *mut RawOffice);
    fn crustacean_leader_watch_is_original(office: *mut RawOffice) -> i32;
    fn crustacean_leader_watch_has_connected(office: *mut RawOffice) -> i32;
    fn crustacean_leader_watch_report_wrong_file(office: *mut RawOffice);
    fn crustacean_leader_watch_keep_record(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_leader_watch_adopt_record(office: *mut RawOffice);
    fn crustacean_leader_watch_adopt_leader(office: *mut RawOffice);
    fn crustacean_leader_watch_reconnection_delay(office: *mut RawOffice) -> f64;
    fn crustacean_leader_watch_gather(office: *mut RawOffice) -> usize;
    fn crustacean_leader_watch_answer(office: *mut RawOffice) -> i32;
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
        unsafe { crustacean_leader_watch_drop(self.raw()) };
    }
}

impl Coordinators for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn ask(&self, coordinator: usize) -> Operation<()> {
        finished(unsafe { crustacean_leader_watch_ask(self.raw(), coordinator) })
    }

    fn follow(&self) {
        unsafe { crustacean_leader_watch_follow(self.raw()) };
    }

    fn record(&self) -> Record {
        let answer = unsafe { crustacean_leader_watch_is_original(self.raw()) };
        flagged(answer, Record::Original, Record::Intermediate)
    }

    fn contact(&self) -> Contact {
        let answer = unsafe { crustacean_leader_watch_has_connected(self.raw()) };
        flagged(answer, Contact::Repeated, Contact::First)
    }

    fn report_wrong_file(&self) {
        unsafe { crustacean_leader_watch_report_wrong_file(self.raw()) };
    }

    fn keep_record(&self) -> Operation<()> {
        finished(unsafe { crustacean_leader_watch_keep_record(self.raw()) })
    }

    fn adopt_record(&self) {
        unsafe { crustacean_leader_watch_adopt_record(self.raw()) };
    }

    fn adopt_leader(&self) {
        unsafe { crustacean_leader_watch_adopt_leader(self.raw()) };
    }

    fn reconnection_delay(&self) -> f64 {
        unsafe { crustacean_leader_watch_reconnection_delay(self.raw()) }
    }

    fn gather(&self) -> usize {
        unsafe { crustacean_leader_watch_gather(self.raw()) }
    }

    fn answer(&self) -> Answer {
        match unsafe { crustacean_leader_watch_answer(self.raw()) } {
            0 => Answer::Unreachable,
            1 => Answer::Undecided,
            2 => Answer::Forwarded,
            _ => Answer::Elected,
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_leader_watch_hold(
    office: NonNull<RawOffice>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run::<()>(follow_leader(FlowOffice { office, host }))
}
