use crustacean_commit_proxy::assembly::{Assembly, Part, Place, Progress};

use crustacean_exported::exported;
const NEW: i32 = 0;
const COMPLETING: i32 = 1;
const REPEATED: i32 = 2;
const REPEATED_AFTER_ALL: i32 = 3;

unsafe fn receive(assembly: *mut Assembly, sequence: i64, place: Place) -> i32 {
    match unsafe { &mut *assembly }.receive(sequence, place) {
        Part::New(Progress::Partial) => NEW,
        Part::New(Progress::Whole) => COMPLETING,
        Part::Repeated(Progress::Partial) => REPEATED,
        Part::Repeated(Progress::Whole) => REPEATED_AFTER_ALL,
    }
}

#[exported]
pub extern "C-unwind" fn crustacean_assembly_create() -> *mut Assembly {
    Box::into_raw(Box::default())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_assembly_destroy(assembly: *mut Assembly) {
    drop(unsafe { Box::from_raw(assembly) });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_assembly_receive(
    assembly: *mut Assembly,
    sequence: i64,
) -> i32 {
    unsafe { receive(assembly, sequence, Place::Within) }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_assembly_receive_last(
    assembly: *mut Assembly,
    sequence: i64,
) -> i32 {
    unsafe { receive(assembly, sequence, Place::Last) }
}
