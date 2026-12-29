use std::{ffi::OsStr, os::unix::ffi::OsStrExt, path::Path, ptr::NonNull};

use crustacean_coordination::{
    bureau::{Bureau, coordinate},
    folders::coordinators_within,
};
use crustacean_core::error::ErrorCode;
use crustacean_exported::exported;
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::TryFutureExt;

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    host::FlowHost,
    memory::{Collector, Items},
};

#[repr(C)]
pub struct RawBureau {
    _opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_bureau_drop(bureau: *mut RawBureau);
    fn crustacean_bureau_work(bureau: *mut RawBureau) -> *mut RawOperation;
    fn crustacean_bureau_report_failure(bureau: *mut RawBureau, fault: Outcome);
}

struct FlowBureau(NonNull<RawBureau>);

impl Drop for FlowBureau {
    fn drop(&mut self) {
        unsafe { crustacean_bureau_drop(self.0.as_ptr()) };
    }
}

impl Bureau for FlowBureau {
    fn work(&self) -> Operation<()> {
        finished(unsafe { crustacean_bureau_work(self.0.as_ptr()) })
    }

    fn report_failure(&self, fault: &Fault) {
        unsafe { crustacean_bureau_report_failure(self.0.as_ptr(), Outcome::from(*fault)) };
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_bureau_coordinate(
    bureau: NonNull<RawBureau>,
    completion: RawCompletion,
) -> u64 {
    completion.run::<()>(coordinate(FlowBureau(bureau)).map_ok(|never| match never {}))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_bureau_coordinators_within(
    folder: Items<u8>,
    found: Collector<Items<u8>>,
) -> Outcome {
    let folder = Path::new(OsStr::from_bytes(unsafe { folder.as_slice() }));
    let coordinators = coordinators_within(&FlowHost { id: [0; 2] }, folder);
    Outcome::from(
        coordinators
            .map(|folders| {
                folders.iter().for_each(|folder| {
                    found.extend([Items::from(folder.as_os_str().as_bytes())]);
                });
            })
            .map_err(|_| Fault::genuine(ErrorCode::IO_ERROR)),
    )
}
