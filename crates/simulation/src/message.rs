use std::{
    ffi::c_void,
    task::{Context, Poll},
};

use bytes::Bytes;
use crustacean_coordination::{
    ask::{Ask, Reply},
    codec::Coded,
};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::{FutureExt, Stream, StreamExt, TryFutureExt, future::ready, stream::poll_fn};

use crate::{
    flow::{FlowStream, Outcome, RawOperation, Text, fetched},
    memory::Items,
};

pub fn asked<A: Coded + 'static>(operation: *mut RawOperation) -> Operation<A> {
    fetched(operation)
        .and_then(|answer| ready(A::decoded(answer.into())))
        .boxed_local()
}

#[repr(C)]
pub struct RawReply {
    opaque: [u8; 0],
}

#[repr(C)]
struct Envelope {
    contents: *mut c_void,
    reply: *mut RawReply,
}

unsafe extern "C-unwind" {
    fn crustacean_message_open(message: *mut c_void) -> Envelope;
    fn crustacean_reply_send(reply: *mut RawReply, answer: Items<u8>);
    fn crustacean_reply_fail(reply: *mut RawReply, outcome: Outcome);
    fn crustacean_reply_drop(reply: *mut RawReply);
}

pub struct FlowReply(pub *mut RawReply);

impl FlowReply {
    pub fn send(&self, answer: &impl Coded) {
        let encoded = answer.encoded();
        unsafe { crustacean_reply_send(self.0, Items::from(encoded.as_slice())) };
    }

    pub fn fail(&self, fault: Fault) {
        unsafe { crustacean_reply_fail(self.0, Outcome::from(fault)) };
    }
}

impl Drop for FlowReply {
    fn drop(&mut self) {
        unsafe { crustacean_reply_drop(self.0) };
    }
}

impl<A: Coded + 'static> From<FlowReply> for Reply<A> {
    fn from(reply: FlowReply) -> Self {
        Self::new(move |outcome: Result<A, Fault>| match outcome {
            Ok(answer) => reply.send(&answer),
            Err(fault) => reply.fail(fault),
        })
    }
}

pub struct Message {
    pub contents: Bytes,
    pub reply: FlowReply,
}

impl Message {
    pub fn into_ask<Q: Coded, A: Coded + 'static>(self) -> Result<Ask<Q, A>, Fault> {
        Ok(Ask {
            question: Q::decoded(self.contents)?,
            reply: Reply::from(self.reply),
        })
    }
}

impl Message {
    fn received(message: u64) -> Self {
        let envelope = unsafe { crustacean_message_open(message as *mut c_void) };
        Self {
            contents: Text::received(envelope.contents).to_vec().into(),
            reply: FlowReply(envelope.reply),
        }
    }
}

pub struct Listener<T> {
    arrivals: FlowStream,
    translate: fn(Message) -> Result<T, Fault>,
}

impl<T> Listener<T> {
    pub unsafe fn new(
        listener: *mut RawOperation,
        translate: fn(Message) -> Result<T, Fault>,
    ) -> Self {
        Self {
            arrivals: unsafe { FlowStream::new(listener) },
            translate,
        }
    }

    fn poll(&mut self, context: &mut Context<'_>) -> Poll<Option<Result<T, Fault>>> {
        let translate = self.translate;
        let arrived = self.arrivals.poll_next_unpin(context);
        arrived.map(|next| next.map(|sent| sent.map(Message::received).and_then(translate)))
    }
}

pub fn in_order<T: 'static>(
    mut listeners: Vec<Listener<T>>,
) -> impl Stream<Item = Result<T, Fault>> + Unpin {
    poll_fn(move |context| {
        let mut polls = listeners.iter_mut().map(|listener| listener.poll(context));
        let arrived = polls.find(Poll::is_ready).unwrap_or(Poll::Pending);
        if arrived.is_ready() {
            listeners
                .iter_mut()
                .for_each(|listener| listener.arrivals.rest());
        }
        arrived
    })
}
