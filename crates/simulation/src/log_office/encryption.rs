use std::ptr::NonNull;

use crustacean_exported::exported;
use crustacean_log::reception::{Encryption, EncryptionDesk, check_encryption};
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::flow::{Outcome, RawCompletion, RawOperation, finished};

#[repr(C)]
pub struct RawOffice {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_log_encryption_drop(office: *mut RawOffice);
    fn crustacean_log_encryption_prepare(office: *mut RawOffice);
    fn crustacean_log_encryption_news(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_log_encryption_ask(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_log_encryption_report_answer(office: *mut RawOffice);
    fn crustacean_log_encryption_report_failure(office: *mut RawOffice, fault: Outcome);
    fn crustacean_log_encryption_report_contradiction(office: *mut RawOffice);
    fn crustacean_log_encryption_adopt(office: *mut RawOffice) -> *mut RawOperation;
    fn crustacean_log_encryption_report_adopted(office: *mut RawOffice);
    fn crustacean_log_encryption_agreement(office: *mut RawOffice) -> i32;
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
        unsafe { crustacean_log_encryption_drop(self.raw()) };
    }
}

impl EncryptionDesk for FlowOffice {
    fn prepare(&self) {
        unsafe { crustacean_log_encryption_prepare(self.raw()) };
    }

    fn news(&self) -> Operation<()> {
        finished(unsafe { crustacean_log_encryption_news(self.raw()) })
    }

    fn ask(&self) -> Operation<()> {
        finished(unsafe { crustacean_log_encryption_ask(self.raw()) })
    }

    fn report_answer(&self) {
        unsafe { crustacean_log_encryption_report_answer(self.raw()) };
    }

    fn report_failure(&self, fault: &Fault) {
        unsafe { crustacean_log_encryption_report_failure(self.raw(), Outcome::from(*fault)) };
    }

    fn report_contradiction(&self) {
        unsafe { crustacean_log_encryption_report_contradiction(self.raw()) };
    }

    fn adopt(&self) -> Operation<()> {
        finished(unsafe { crustacean_log_encryption_adopt(self.raw()) })
    }

    fn report_adopted(&self) {
        unsafe { crustacean_log_encryption_report_adopted(self.raw()) };
    }

    fn encryption(&self) -> Encryption {
        match unsafe { crustacean_log_encryption_agreement(self.raw()) } {
            0 => Encryption::Unknown,
            1 => Encryption::Agreed,
            _ => Encryption::Contradicted,
        }
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_log_encryption_hold(
    office: NonNull<RawOffice>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(check_encryption(FlowOffice { office }))
}
