use std::ffi::c_void;

use crustacean_core::tag::Tag;
use crustacean_exported::exported;
use crustacean_log_system::frame::Frame;

use crate::{log_system::placement::RawTag, memory::Items};

#[exported]
pub unsafe extern "C-unwind" fn crustacean_frame_header(
    subsequence: u32,
    tags: Items<RawTag>,
    message_length: usize,
    context: *mut c_void,
    write: extern "C-unwind" fn(*mut c_void, *const u8, usize),
) {
    let tags: Vec<Tag> = unsafe { tags.as_slice() }
        .iter()
        .copied()
        .map(Tag::from)
        .collect();
    let frame = Frame {
        subsequence,
        tags: &tags,
        message_length,
    };
    let header = frame.header();
    write(context, header.as_ptr(), header.len());
}
