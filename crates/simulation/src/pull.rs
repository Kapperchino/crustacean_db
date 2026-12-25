use std::{ffi::c_void, ptr::NonNull};

use crustacean_core::version::Version;
use crustacean_exported::exported;
use crustacean_log::pull::{Arrival, Cursor, Knowledge, Pull, Source};
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, finished},
    log::Era,
    memory::Items,
    queue::shared,
};

unsafe extern "C-unwind" {
    fn crustacean_source_changed(source: *mut c_void) -> *mut RawOperation;
    fn crustacean_source_peek(source: *mut c_void, begin: i64, end: i64) -> Outcome;
    fn crustacean_source_destroy(source: *mut c_void);
    fn crustacean_cursor_more(cursor: *mut c_void) -> *mut RawOperation;
    fn crustacean_cursor_next_arrival(cursor: *mut c_void, messages: *mut c_void) -> Outcome;
    fn crustacean_cursor_version(cursor: *mut c_void) -> i64;
    fn crustacean_cursor_popped(cursor: *mut c_void) -> i64;
    fn crustacean_cursor_least_known_committed(cursor: *mut c_void) -> i64;
    fn crustacean_cursor_destroy(cursor: *mut c_void);
}

struct FlowCursor(NonNull<c_void>);

impl Drop for FlowCursor {
    fn drop(&mut self) {
        unsafe { crustacean_cursor_destroy(self.0.as_ptr()) };
    }
}

impl Cursor for FlowCursor {
    fn more(&self) -> Operation<()> {
        finished(unsafe { crustacean_cursor_more(self.0.as_ptr()) })
    }

    fn next_arrival(&self) -> Result<Option<Arrival>, Fault> {
        let mut messages: Vec<u8> = Vec::new();
        let buffer = (&raw mut messages).cast();
        let arrived = unsafe { crustacean_cursor_next_arrival(self.0.as_ptr(), buffer) };
        let version = Version(arrived.result()? as i64);
        Ok((version != Version::NONE).then(|| Arrival {
            version,
            messages: messages.into(),
        }))
    }

    fn version(&self) -> Version {
        Version(unsafe { crustacean_cursor_version(self.0.as_ptr()) })
    }

    fn popped(&self) -> Version {
        Version(unsafe { crustacean_cursor_popped(self.0.as_ptr()) })
    }

    fn least_known_committed(&self) -> Version {
        Version(unsafe { crustacean_cursor_least_known_committed(self.0.as_ptr()) })
    }
}

struct FlowSource(NonNull<c_void>);

impl Drop for FlowSource {
    fn drop(&mut self) {
        unsafe { crustacean_source_destroy(self.0.as_ptr()) };
    }
}

impl Source for FlowSource {
    fn changed(&self) -> Operation<()> {
        finished(unsafe { crustacean_source_changed(self.0.as_ptr()) })
    }

    fn peek(&self, begin: Version, end: Option<Version>) -> Result<Option<Box<dyn Cursor>>, Fault> {
        let end = end.unwrap_or(Version::NONE);
        let peeked = unsafe { crustacean_source_peek(self.0.as_ptr(), begin.0, end.0) };
        let cursor = NonNull::new(peeked.result()? as *mut c_void);
        Ok(cursor.map(|cursor| Box::new(FlowCursor(cursor)) as Box<dyn Cursor>))
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_buffer_append(buffer: &mut Vec<u8>, bytes: Items<u8>) {
    buffer.extend_from_slice(unsafe { bytes.as_slice() });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_generation_pull(
    era: *const Era,
    source: NonNull<c_void>,
    begin: i64,
    end: i64,
    popped_is_known_committed: i32,
    completion: RawCompletion,
) -> u64 {
    let pull = Pull {
        generation: unsafe { shared(era) },
        source: Box::new(FlowSource(source)),
        begin: Version(begin),
        end: Some(Version(end)).filter(|end| *end != Version::NONE),
        knowledge: match popped_is_known_committed {
            0 => Knowledge::Untold,
            _ => Knowledge::FromPops,
        },
    };
    completion.run(pull.run())
}
