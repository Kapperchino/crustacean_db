use std::ffi::c_void;

use crustacean_commit_proxy::logs::{Layout, LogEntry};
use crustacean_core::version::Version;
use crustacean_exported::exported;

use crate::memory::Items;

#[repr(C)]
pub struct RawLayout {
    versions_per_block: i64,
    part_bytes: usize,
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_log_parts(
    destination: Items<u8>,
    version: i64,
    layout: RawLayout,
    value: Items<u8>,
    context: *mut c_void,
    visit: extern "C-unwind" fn(*mut c_void, Items<u8>, Items<u8>),
) {
    let layout = Layout {
        versions_per_block: layout.versions_per_block,
        part_bytes: layout.part_bytes,
    };
    let (destination, value) = unsafe { (destination.as_slice(), value.as_slice()) };
    LogEntry::new(destination, Version(version), layout)
        .parts(value)
        .for_each(|part| visit(context, part.key.as_ref().into(), part.value.into()));
}
