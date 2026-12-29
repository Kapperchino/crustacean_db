use std::{ffi::OsStr, os::unix::ffi::OsStrExt, path::Path};

use crustacean_exported::exported;
use crustacean_native_client::{
    libraries::{Afterlife, Loaded, Release, Support, copies},
    multi_version::Protocol,
};
use crustacean_runtime::fault::Fault;

use crate::{
    flow::Outcome,
    host::FlowHost,
    memory::{Collector, Items, flagged},
};

const HOST: FlowHost = FlowHost { id: [0; 2] };

unsafe fn path_of(text: &Items<u8>) -> &Path {
    Path::new(OsStr::from_bytes(unsafe { text.as_slice() }))
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_library_load(
    path: Items<u8>,
    is_removed: i32,
    api_version: i32,
    functions: *mut *mut std::ffi::c_void,
    capacity: usize,
) -> Outcome {
    let path = unsafe { path_of(&path) };
    let load = || -> Result<(), Fault> {
        let afterlife = flagged(is_removed, Afterlife::Removed, Afterlife::Kept);
        let found = Loaded::open(&HOST, path, afterlife)?.functions(&HOST, path, api_version)?;
        (found.len() == capacity)
            .then(|| unsafe { functions.copy_from_nonoverlapping(found.as_ptr(), capacity) })
            .ok_or_else(|| Fault::violated("every client function has its place"))
    };
    load().into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_library_copies(
    path: Items<u8>,
    threads: i32,
    folder: Items<u8>,
    found: Collector<Items<u8>>,
) -> Outcome {
    let (path, folder) = unsafe { (path_of(&path), path_of(&folder)) };
    copies(&HOST, path, threads as usize, folder)
        .map(|copies| {
            found.extend(
                copies
                    .iter()
                    .map(|copy| Items::from(copy.as_os_str().as_bytes())),
            );
        })
        .into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_library_release(
    text: Items<u8>,
    protocol: &mut u64,
    is_supported: &mut i32,
    name: Collector<Items<u8>>,
) -> Outcome {
    let text = String::from_utf8_lossy(unsafe { text.as_slice() });
    Release::read(&text)
        .map(|release| {
            *protocol = release.protocol.0;
            *is_supported = i32::from(release.support() == Support::Full);
            name.extend([Items::from(release.name.as_bytes())]);
        })
        .into()
}

unsafe fn known_as(name: &Items<u8>) -> Release {
    Release {
        protocol: Protocol(0),
        name: String::from_utf8_lossy(unsafe { name.as_slice() }).into_owned(),
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_library_thread_name(
    release: Items<u8>,
    thread: i32,
    name: Collector<Items<u8>>,
) {
    let thread_name = unsafe { known_as(&release) }.thread_name(thread as usize);
    name.extend([Items::from(thread_name.as_bytes())]);
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_library_trace_identifier(
    release: Items<u8>,
    base: Items<u8>,
    thread: i32,
    identifier: Collector<Items<u8>>,
) {
    let base = String::from_utf8_lossy(unsafe { base.as_slice() });
    let text = unsafe { known_as(&release) }.trace_identifier(&base, thread as usize);
    identifier.extend([Items::from(text.as_bytes())]);
}
