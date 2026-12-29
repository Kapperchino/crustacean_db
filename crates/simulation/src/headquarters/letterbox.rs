use std::ptr::NonNull;

use crustacean_cluster_controller::candidacy::{
    Letterbox, Mail, ReplacementPace, await_replacement,
};
use crustacean_exported::exported;

use crate::{flow::RawCompletion, host::FlowHost, memory::flagged};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_letterbox_drop(office: *mut RawOffice);
    fn crustacean_letterbox_is_waiting(office: *mut RawOffice) -> i32;
    fn crustacean_letterbox_pace(office: *mut RawOffice) -> ReplacementPace;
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
        unsafe { crustacean_letterbox_drop(self.raw()) };
    }
}

impl Letterbox for FlowOffice {
    type Host = FlowHost;

    fn host(&self) -> &FlowHost {
        &self.host
    }

    fn mail(&self) -> Mail {
        let answer = unsafe { crustacean_letterbox_is_waiting(self.raw()) };
        flagged(answer, Mail::Waiting, Mail::Empty)
    }

    fn pace(&self) -> ReplacementPace {
        unsafe { crustacean_letterbox_pace(self.raw()) }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_letterbox_hold(
    office: NonNull<RawOffice>,
    server: *const [u64; 2],
    completion: RawCompletion,
) -> u64 {
    let host = FlowHost {
        id: unsafe { *server },
    };
    completion.run::<()>(await_replacement(FlowOffice { office, host }))
}
