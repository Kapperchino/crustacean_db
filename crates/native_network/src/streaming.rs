use std::{cell::Cell, rc::Rc};

use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    conveyor::Conveyor,
    event::Event,
    fault::Fault,
    host::Host,
    priority::Priority,
    promise::{Promise, Promised},
};
use crustacean_transport::{failure::Breach, network::Manner, station::Station};
use crustacean_wire::{
    identity::Identified,
    interface::stream::Acknowledgement,
    reply::{ReplyPromise, Streamed},
    value::{Member, Value},
};
use futures::{FutureExt, future::select};

use crate::service::{Interface, Mail, Place, Post, Receiver, read};

const LOST: Fault = Fault::genuine(ErrorCode::REQUEST_MAYBE_DELIVERED);
const UNAUTHORIZED: Fault = Fault::genuine(ErrorCode::UNAUTHORIZED_ATTEMPT);
const DISCONNECTED: Fault = Fault::genuine(ErrorCode::CONNECTION_FAILED);

#[derive(Clone, Copy, Default)]
struct Receipts {
    place: Option<Place>,
    sequence: u16,
    bytes: i64,
}

struct Course<T> {
    interface: Rc<Interface>,
    origin: Place,
    replies: Conveyor<T>,
    connected: Promise<()>,
    receipts: Cell<Receipts>,
}

impl<T: Streamed> Course<T> {
    fn acknowledge(&self, outcome: Result<Acknowledgement, ErrorCode>) {
        if let Some(place) = self.receipts.get().place {
            let network = self.interface.network();
            let sent = place.send(network, &outcome, Manner::Connected);
            sent.unwrap_or_default();
        }
    }

    fn connect(&self) {
        if !self.connected.is_settled() {
            self.connected.settle(Ok(()));
        }
    }

    fn accept(&self, reply: T, sender: Mail) {
        let known = self.receipts.get();
        let place = reply.acknowledgements().map(|token| Place {
            contact: sender.sender,
            token,
        });
        self.receipts.set(Receipts {
            place: place.or(known.place),
            sequence: known.sequence.wrapping_add(1),
            ..known
        });
        if place.is_some() {
            self.connect();
        }
        match reply.sequence() == known.sequence {
            true => self.replies.put(reply),
            false => {
                let mismatch = Event::error(c"StreamSequenceMismatch")
                    .unnamed()
                    .detail(c"Expected", i64::from(known.sequence))
                    .detail(c"Actual", i64::from(reply.sequence()));
                self.interface.network().station().report(mismatch);
                self.replies.end(DISCONNECTED);
            }
        }
    }

    fn refuse(&self, error: ErrorCode) {
        if error == ErrorCode::BROKEN_PROMISE {
            let failures = self.interface.network().failures();
            failures.note_missing(self.origin.endpoint());
        }
        self.connect();
        self.replies.end(Fault::genuine(error));
    }

    fn take_leave(&self) {
        if !self.replies.has_ended() {
            self.acknowledge(Err(ErrorCode::OPERATION_OBSOLETE));
        }
    }
}

struct Landing<T>(Rc<Course<T>>);

impl<T: Identified + Value + Streamed + 'static> Receiver for Landing<T> {
    fn receive(&self, mail: Mail) -> Result<(), Fault> {
        let outcome: Result<T, ErrorCode> = read(mail.message.clone())?;
        match outcome {
            Ok(reply) => self.0.accept(reply, mail),
            Err(error) => self.0.refuse(error),
        }
        Ok(())
    }

    fn name(&self) -> &'static str {
        std::any::type_name::<T>()
    }
}

async fn attend<T: Streamed>(
    course: Rc<Course<T>>,
    post: Post,
    left: Promised<()>,
) -> Result<(), Fault> {
    let failures = course.interface.network().failures().clone();
    let lost = failures.until_disconnected(course.origin.endpoint());
    let lost = async {
        lost.await.unwrap_or_default();
        course.replies.end(DISCONNECTED);
    };
    let over = select(lost.boxed_local(), course.replies.ended());
    let connected = course.connected.promised();
    let abandoned = async {
        left.await.unwrap_or_default();
        connected.await.unwrap_or_default();
    };
    select(over, abandoned.boxed_local()).await;
    course.take_leave();
    drop(post);
    Ok(())
}

pub struct Streaming<T> {
    course: Rc<Course<T>>,
    left: Promise<()>,
}

impl<T> Streaming<T>
where
    T: Identified + Value + Streamed + 'static,
{
    pub fn open<Q: Identified + Member>(
        interface: &Rc<Interface>,
        channel: u32,
        request: impl FnOnce(ReplyPromise<T>) -> Q,
    ) -> Self {
        let origin = interface.channel(channel);
        let course = Rc::new(Course {
            interface: interface.clone(),
            origin,
            replies: Conveyor::default(),
            connected: Promise::default(),
            receipts: Cell::default(),
        });
        let streaming = Self {
            course,
            left: Promise::default(),
        };
        streaming.start(request);
        streaming
    }

    fn start<Q: Identified + Member>(&self, request: impl FnOnce(ReplyPromise<T>) -> Q) {
        let course = &self.course;
        let (network, origin) = (course.interface.network(), course.origin);
        let failures = network.failures();
        let is_lost = failures
            .clone()
            .until_disconnected(origin.endpoint())
            .now_or_never();
        match (is_lost, failures.breach(origin.endpoint())) {
            (Some(_), Some(Breach::Forbidden)) => course.replies.end(UNAUTHORIZED),
            (Some(_), _) => course.replies.end(LOST),
            (None, _) => {
                let landing = Landing(course.clone());
                let priority = Priority::DEFAULT_PROMISE_ENDPOINT;
                let token = network.station().random_id().as_stream();
                let post = Post::open(network, token, landing, priority);
                let request = request(ReplyPromise::to(post.token()));
                let sent = origin.send(network, &request, Manner::Connecting);
                let attending = attend(course.clone(), post, self.left.promised());
                network.station().spawn(attending.map(drop).boxed_local());
                sent.unwrap_or_else(|fault| course.replies.end(fault));
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.course.replies.is_empty()
    }

    pub fn emptied(&self) -> Promised<()> {
        self.course.replies.emptied()
    }

    pub fn failed(&self) -> Promised<()> {
        self.course.replies.failed()
    }

    pub async fn next(&self) -> Result<T, Fault> {
        let reply = self.course.replies.next().await?;
        let known = self.course.receipts.get();
        let bytes = known.bytes + reply.expected_bytes();
        self.course.receipts.set(Receipts { bytes, ..known });
        self.course.acknowledge(Ok(Acknowledgement { bytes }));
        Ok(reply)
    }
}

impl<T> Drop for Streaming<T> {
    fn drop(&mut self) {
        self.left.settle(Ok(()));
    }
}
