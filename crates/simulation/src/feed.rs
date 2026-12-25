use crustacean_exported::exported;
use crustacean_storage_server::feed::{Audience, Clip};

use crate::memory::{Items, Span};

#[repr(C)]
pub struct RawClip {
    range: Span,
    kind: u32,
}

unsafe fn audience<'a>(range: &'a Span) -> Audience<'a> {
    unsafe { Audience::new(range.begin.as_slice(), range.end.as_slice()) }
}

impl From<Clip<'_>> for RawClip {
    fn from(clip: Clip<'_>) -> Self {
        let nothing = Span {
            begin: Items::NONE,
            end: Items::NONE,
        };
        match clip {
            Clip::Outside => Self {
                range: nothing,
                kind: 0,
            },
            Clip::Whole => Self {
                range: nothing,
                kind: 1,
            },
            Clip::Part { begin, end } => Self {
                range: Span {
                    begin: Items::from(begin),
                    end: Items::from(end),
                },
                kind: 2,
            },
        }
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_clip_key(range: Span, key: Items<u8>) -> RawClip {
    let key = unsafe { key.as_slice() };
    unsafe { audience(&range) }.clip_key(key).into()
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_feed_clip_range(range: Span, span: Span) -> RawClip {
    let (begin, end) = unsafe { (span.begin.as_slice(), span.end.as_slice()) };
    unsafe { audience(&range) }.clip_range(begin, end).into()
}
