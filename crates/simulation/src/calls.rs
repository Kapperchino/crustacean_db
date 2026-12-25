use std::{
    pin::Pin,
    ptr::NonNull,
    task::{Context, Poll},
};

use crustacean_runtime::fault::Fault;
use futures::{FutureExt, Stream, TryStreamExt};

use crate::flow::{FlowFuture, RawOperation};

#[repr(C)]
pub struct RawCall {
    opaque: [u8; 0],
}

unsafe extern "C-unwind" {
    fn crustacean_call_withhold(call: *mut RawCall);
    fn crustacean_call_drop(call: *mut RawCall);
}

pub struct Caller(NonNull<RawCall>);

impl Caller {
    unsafe fn received(call: u64) -> Self {
        Self(NonNull::new(call as *mut RawCall).expect("an arrived call exists"))
    }

    pub fn raw(&self) -> *mut RawCall {
        self.0.as_ptr()
    }

    pub fn withhold(self) {
        unsafe { crustacean_call_withhold(self.raw()) };
    }
}

impl Drop for Caller {
    fn drop(&mut self) {
        unsafe { crustacean_call_drop(self.raw()) };
    }
}

struct Inbox(FlowFuture);

impl Stream for Inbox {
    type Item = Result<u64, Fault>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let polled = self.0.poll_unpin(context);
        if polled.is_ready() {
            self.0.rearm();
        }
        polled.map(Some)
    }
}

pub unsafe fn arrivals<C>(
    inbox: *mut RawOperation,
    open: impl Fn(Caller) -> C + Unpin,
) -> impl Stream<Item = Result<C, Fault>> + Unpin {
    Inbox(unsafe { FlowFuture::new(inbox) })
        .map_ok(move |call| open(unsafe { Caller::received(call) }))
}
