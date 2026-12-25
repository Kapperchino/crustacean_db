use std::{ffi::c_void, ptr::NonNull};

use bytes::Bytes;
use crustacean_core::{tag::Tag, version::Version};
use crustacean_exported::exported;
use crustacean_log::{
    harvest::Harvest,
    identity::LogId,
    peek::{Caller, Patience, Peek, Reply, Request, Scope},
    peek_stream::{PeekStream, Receiver},
    sessions::{Handoff, Turn},
};
use crustacean_runtime::{fault::Fault, host::Operation};

use crate::{
    flow::{Outcome, RawCompletion, RawOperation, Text, finished},
    log::{Era, RawTag},
    queue::shared,
};

#[repr(C)]
pub struct RawPeek {
    tag: RawTag,
    begin: i64,
    refuse_if_blocked: i32,
    spilled_only: i32,
    session: [u64; 2],
    number: i32,
}

impl From<RawPeek> for Request {
    fn from(raw: RawPeek) -> Self {
        Self {
            tag: Tag::from(raw.tag),
            asked: Handoff {
                begin: Version(raw.begin),
                scope: match raw.spilled_only {
                    0 => Scope::Everything,
                    _ => Scope::SpilledOnly,
                },
            },
            patience: match raw.refuse_if_blocked {
                0 => Patience::Wait,
                _ => Patience::Refuse,
            },
            turn: (raw.number >= 0).then_some(Turn {
                session: LogId(raw.session),
                number: raw.number,
            }),
        }
    }
}

#[repr(C)]
struct RawReply {
    begin: i64,
    end: i64,
    popped: i64,
    latest: i64,
    least_known_committed: i64,
    spilled_only: i32,
    length: usize,
    messages: *const c_void,
}

impl From<&Reply> for RawReply {
    fn from(reply: &Reply) -> Self {
        let optional = |version: Option<Version>| version.unwrap_or(Version::NONE).0;
        Self {
            begin: optional(reply.begin),
            end: reply.end.0,
            popped: optional(reply.popped),
            latest: reply.latest.0,
            least_known_committed: reply.least_known_committed.0,
            spilled_only: i32::from(reply.scope == Scope::SpilledOnly),
            length: reply.messages.length(),
            messages: (&raw const reply.messages).cast(),
        }
    }
}

unsafe extern "C-unwind" {
    fn crustacean_peek_answer(caller: *mut c_void, reply: RawReply);
    fn crustacean_peek_refuse(caller: *mut c_void, code: i32);
    fn crustacean_peek_destroy(caller: *mut c_void);
    fn crustacean_receiver_ready(receiver: *mut c_void) -> *mut RawOperation;
    fn crustacean_receiver_send(receiver: *mut c_void, reply: RawReply) -> Outcome;
    fn crustacean_receiver_end(receiver: *mut c_void, code: i32);
    fn crustacean_receiver_peer(receiver: *mut c_void) -> *mut c_void;
    fn crustacean_receiver_destroy(receiver: *mut c_void);
}

struct FlowCaller(NonNull<c_void>);

impl Drop for FlowCaller {
    fn drop(&mut self) {
        unsafe { crustacean_peek_destroy(self.0.as_ptr()) };
    }
}

impl Caller for FlowCaller {
    fn answer(self: Box<Self>, reply: Reply) {
        unsafe { crustacean_peek_answer(self.0.as_ptr(), RawReply::from(&reply)) };
    }

    fn refuse(self: Box<Self>, fault: Fault) {
        unsafe { crustacean_peek_refuse(self.0.as_ptr(), fault.code.0) };
    }
}

struct FlowReceiver(NonNull<c_void>);

impl Drop for FlowReceiver {
    fn drop(&mut self) {
        unsafe { crustacean_receiver_destroy(self.0.as_ptr()) };
    }
}

impl Receiver for FlowReceiver {
    fn ready(&self) -> Operation<()> {
        finished(unsafe { crustacean_receiver_ready(self.0.as_ptr()) })
    }

    fn send(&self, reply: Reply) -> Result<(), Fault> {
        let sent = unsafe { crustacean_receiver_send(self.0.as_ptr(), RawReply::from(&reply)) };
        sent.finished()
    }

    fn end(&self, fault: Fault) {
        unsafe { crustacean_receiver_end(self.0.as_ptr(), fault.code.0) };
    }

    fn peer(&self) -> Bytes {
        let peer = Text::received(unsafe { crustacean_receiver_peer(self.0.as_ptr()) });
        peer.to_vec().into()
    }
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_harvest_copy(harvest: &Harvest, into: *mut u8) {
    let into = unsafe { std::slice::from_raw_parts_mut(into, harvest.length()) };
    harvest.slices().fold(into, |rest, slice| {
        let (filled, rest) = rest.split_at_mut(slice.len());
        filled.copy_from_slice(slice);
        rest
    });
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_generation_peek(
    era: *const Era,
    peek: RawPeek,
    caller: NonNull<c_void>,
    completion: RawCompletion,
) -> u64 {
    let peek = Peek {
        generation: unsafe { shared(era) },
        request: Request::from(peek),
        caller: Box::new(FlowCaller(caller)),
    };
    completion.run(peek.run())
}

#[exported]
pub unsafe extern "C-unwind" fn crustacean_generation_stream_peeks(
    era: *const Era,
    peek: RawPeek,
    receiver: NonNull<c_void>,
    completion: RawCompletion,
) -> u64 {
    let request = Request::from(peek);
    let stream = PeekStream {
        generation: unsafe { shared(era) },
        tag: request.tag,
        asked: request.asked,
        patience: request.patience,
        receiver: Box::new(FlowReceiver(receiver)),
    };
    completion.run(stream.run())
}
