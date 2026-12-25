use std::{cell::RefCell, rc::Rc, task::Poll};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, tag::Tag};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
};
use futures::{
    FutureExt,
    future::{self, Either, try_join},
    poll,
};

use crate::{
    generation::Generation,
    peek::{Caller, Patience, Peek, Reply, Request},
    sessions::Handoff,
};

const UNANSWERED: Fault = Fault::genuine(ErrorCode::BROKEN_PROMISE);

pub trait Receiver {
    fn ready(&self) -> Operation<()>;
    fn send(&self, reply: Reply) -> Result<(), Fault>;
    fn end(&self, fault: Fault);
    fn peer(&self) -> Bytes;
}

type Letterbox = Rc<RefCell<Option<Result<Reply, Fault>>>>;

struct Correspondent(Letterbox);

impl Caller for Correspondent {
    fn answer(self: Box<Self>, reply: Reply) {
        self.0.replace(Some(Ok(reply)));
    }

    fn refuse(self: Box<Self>, fault: Fault) {
        self.0.replace(Some(Err(fault)));
    }
}

pub struct PeekStream<H: Host> {
    pub generation: Rc<Generation<H>>,
    pub tag: Tag,
    pub asked: Handoff,
    pub patience: Patience,
    pub receiver: Box<dyn Receiver>,
}

impl<H: Host> PeekStream<H> {
    pub async fn run(self) -> Result<(), Fault> {
        let mut conversation = Conversation::open(self);
        let mut sent = conversation.send_next().await;
        while sent.is_ok() {
            sent = conversation.send_next().await;
        }
        sent.or_else(|fault| conversation.conclude(fault))
    }

    async fn next_reply(&self) -> Result<Reply, Fault> {
        let ready = self.receiver.ready();
        let mut peek = self.peek().boxed_local();
        let peek = match poll!(&mut peek) {
            Poll::Ready(reply) => Either::Left(future::ready(reply)),
            Poll::Pending => Either::Right(peek),
        };
        let ((), reply) = try_join(ready, peek).await?;
        Ok(reply)
    }

    async fn peek(&self) -> Result<Reply, Fault> {
        let letterbox = Letterbox::default();
        let peek = Peek {
            generation: self.generation.clone(),
            request: Request {
                tag: self.tag,
                asked: self.asked,
                patience: self.patience,
                turn: None,
            },
            caller: Box::new(Correspondent(letterbox.clone())),
        };
        peek.run().await?;
        letterbox.take().unwrap_or(Err(UNANSWERED))
    }
}

#[derive(Clone, Copy)]
enum Progress {
    Open,
    Concluded,
}

struct Conversation<H: Host> {
    stream: PeekStream<H>,
    progress: Progress,
}

impl<H: Host> Drop for Conversation<H> {
    fn drop(&mut self) {
        match self.progress {
            Progress::Open => self.leave(Fault::CANCELLED),
            Progress::Concluded => {}
        }
    }
}

impl<H: Host> Conversation<H> {
    fn open(stream: PeekStream<H>) -> Self {
        let streams = &stream.generation.shared.peek_streams;
        streams.set(streams.get() + 1);
        Self {
            stream,
            progress: Progress::Open,
        }
    }

    async fn send_next(&mut self) -> Result<(), Fault> {
        let stream = &mut self.stream;
        let reply = stream.next_reply().await?;
        let end = reply.end;
        let next = Handoff {
            begin: end,
            scope: reply.scope,
        };
        stream.receiver.send(Reply {
            begin: Some(stream.asked.begin),
            ..reply
        })?;
        stream.asked = next;
        let (host, shared) = (&stream.generation.host, &stream.generation.shared);
        let rest = match end > stream.generation.version.get() {
            true => shared.tuning.peek_delay,
            false => 0.0,
        };
        host.pause(rest, host.priority()).await
    }

    fn leave(&mut self, fault: Fault) {
        self.progress = Progress::Concluded;
        let PeekStream {
            generation,
            receiver,
            tag,
            ..
        } = &self.stream;
        let streams = &generation.shared.peek_streams;
        streams.set(streams.get() - 1);
        let ended = Event::new(Severity::Debug, c"TLogPeekStreamEnd").because(fault);
        generation.host.mention(ended, |ended| {
            let peer = receiver.peer();
            let ends = generation.shared.edition.stream_ends;
            ends.describe(ended, *tag)
                .detail(c"PeerAddr", &peer)
                .detail(c"PeerAddress", &peer)
        });
    }

    fn conclude(mut self, fault: Fault) -> Result<(), Fault> {
        self.leave(fault);
        match fault.code {
            ErrorCode::END_OF_STREAM | ErrorCode::OPERATION_OBSOLETE => {
                self.stream.receiver.end(fault);
                Ok(())
            }
            _ => Err(fault),
        }
    }
}
