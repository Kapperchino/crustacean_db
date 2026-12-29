use std::{cell::RefCell, collections::VecDeque, marker::PhantomData, rc::Rc};

use bytes::Bytes;
use crustacean_core::{address::Contact, error::ErrorCode};
use crustacean_runtime::{
    fault::Fault,
    host::Host,
    priority::Priority,
    promise::{Promise, Promised},
    trigger::Trigger,
};
use crustacean_transport::{
    directory::Stream,
    failure::{Breach, Endpoint},
    network::Manner,
    station::{Content, Service, Station, Trust},
};
use crustacean_wire::{
    identity::Identified,
    interface::common::{PingRequest, Void},
    packet::{decode, encode},
    reply::{Audience, ReplyPromise, Request},
    uid::Uid,
    value::{Member, Value},
};
use futures::future::{Either, pending, select};

use crate::station::{NativeNetwork, ReceiverId};

const LOST: Fault = Fault::genuine(ErrorCode::REQUEST_MAYBE_DELIVERED);
const UNAUTHORIZED: Fault = Fault::genuine(ErrorCode::UNAUTHORIZED_ATTEMPT);
const REPETITION: f64 = 0.05;
const UNREADABLE: Fault = Fault::genuine(ErrorCode::SERIALIZATION_FAILED);

pub struct Mail {
    pub message: Bytes,
    pub sender: Contact,
    pub departure: Option<Promised<()>>,
}

pub trait Receiver: 'static {
    fn audience(&self) -> Audience {
        Audience::Everyone
    }
    fn admits(&self, trust: Trust) -> Service {
        match (self.audience(), trust) {
            (Audience::Everyone, _) | (Audience::Trusted, Trust::Trusted) => Service::Served,
            (Audience::Trusted, Trust::Untrusted) => Service::Private,
        }
    }
    fn receive(&self, mail: Mail) -> Result<(), Fault>;
    fn name(&self) -> &'static str;
}

pub(crate) fn read<M: Identified + Member>(message: Bytes) -> Result<M, Fault> {
    decode(message).map_err(|_| UNREADABLE)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Place {
    pub contact: Contact,
    pub token: Uid,
}

impl Place {
    pub fn adjusted(self, index: u32) -> Self {
        Self {
            token: self.token.adjusted(index),
            ..self
        }
    }

    pub fn endpoint(&self) -> Endpoint {
        Endpoint {
            address: self.contact.primary,
            token: self.token,
        }
    }

    pub fn send<M: Identified + Member>(
        &self,
        network: &NativeNetwork,
        message: &M,
        manner: Manner,
    ) -> Result<(), Fault> {
        self.forward(network, &encode(message).finish(), manner)
    }

    pub fn forward(
        &self,
        network: &NativeNetwork,
        message: &Bytes,
        manner: Manner,
    ) -> Result<(), Fault> {
        let content = Content::Message(message);
        network
            .send(content, self.token, self.contact, manner)
            .map(drop)
    }
}

#[derive(Clone, Debug)]
pub struct Answered<T> {
    pub answer: T,
    pub message: Bytes,
}

struct ReplyDesk<T>(Promise<Answered<T>>);

impl<T: Identified + Value + Clone + 'static> Receiver for ReplyDesk<T> {
    fn receive(&self, mail: Mail) -> Result<(), Fault> {
        let message = mail.message;
        let outcome: Result<T, ErrorCode> = read(message.clone())?;
        let answered = outcome.map(|answer| Answered { answer, message });
        self.0.settle(answered.map_err(Fault::genuine));
        Ok(())
    }

    fn name(&self) -> &'static str {
        std::any::type_name::<T>()
    }
}

pub(crate) struct Post {
    network: NativeNetwork,
    token: Uid,
    receiver: ReceiverId,
}

impl Post {
    pub(crate) fn token(&self) -> Uid {
        self.token
    }

    pub(crate) fn open(
        network: &NativeNetwork,
        token: Uid,
        receiver: impl Receiver,
        priority: Priority,
    ) -> Self {
        let stream = network.station().employ(receiver, priority);
        Self {
            receiver: stream.receiver,
            token: network.insert(stream, token),
            network: network.clone(),
        }
    }

    fn reserve(
        network: &NativeNetwork,
        token: Uid,
        receiver: impl Receiver,
        priority: Priority,
    ) -> Result<Self, Fault> {
        let stream = network.station().employ(receiver, priority);
        network.reserve(token, stream)?;
        Ok(Self {
            network: network.clone(),
            token,
            receiver: stream.receiver,
        })
    }
}

impl Drop for Post {
    fn drop(&mut self) {
        self.network.remove(self.token, self.receiver);
        self.network.station().dismiss(self.receiver);
    }
}

pub struct Slot<T> {
    post: Post,
    promised: Promised<Answered<T>>,
}

impl<T: Identified + Value + Clone + 'static> Slot<T> {
    pub fn open(network: &NativeNetwork, priority: Priority) -> Self {
        let promise = Promise::default();
        let promised = promise.promised();
        let token = network.station().random_id().as_reply();
        Self {
            post: Post::open(network, token, ReplyDesk(promise), priority),
            promised,
        }
    }

    pub fn reply(&self) -> ReplyPromise<T> {
        ReplyPromise::to(self.post.token)
    }

    pub fn answer(&self) -> Promised<Answered<T>> {
        self.promised.clone()
    }
}

pub struct Interface {
    network: NativeNetwork,
    place: Place,
}

impl Interface {
    pub fn at(network: &NativeNetwork, place: Place) -> Self {
        network.mark_available(place.contact.primary);
        network.refer(place.contact.primary);
        Self {
            network: network.clone(),
            place,
        }
    }

    pub fn network(&self) -> &NativeNetwork {
        &self.network
    }

    pub fn place(&self) -> Place {
        self.place
    }

    pub fn channel(&self, index: u32) -> Place {
        self.place.adjusted(index)
    }

    pub async fn inquire<Q: Request>(
        &self,
        channel: u32,
        request: impl FnOnce(ReplyPromise<Q::Reply>) -> Q,
    ) -> Result<Answered<Q::Reply>, Fault>
    where
        Q::Reply: Clone + 'static,
    {
        let place = self.channel(channel);
        let slot = Slot::open(&self.network, Priority::DEFAULT_PROMISE_ENDPOINT);
        let failures = self.network.failures().clone();
        let lost = Box::pin(failures.until_disconnected(place.endpoint()));
        place.send(&self.network, &request(slot.reply()), Manner::Connecting)?;
        match select(slot.answer(), lost).await {
            Either::Left((answer, _)) => answer,
            Either::Right((lost, _)) => {
                let breach = self.network.failures().breach(place.endpoint());
                lost.and(Err(match breach {
                    Some(Breach::Forbidden) => UNAUTHORIZED,
                    Some(Breach::Missing) | None => LOST,
                }))
            }
        }
    }

    pub async fn insist<Q: Request>(
        &self,
        channel: u32,
        request: impl Fn(ReplyPromise<Q::Reply>) -> Q,
    ) -> Result<Answered<Q::Reply>, Fault>
    where
        Q::Reply: Clone + 'static,
    {
        let mut answer = self.inquire(channel, &request).await;
        while matches!(answer, Err(LOST)) {
            let endpoint = self.channel(channel).endpoint();
            match self.network.failures().breach(endpoint) {
                Some(_) => pending::<()>().await,
                None => {
                    let host = self.network.station();
                    host.pause_about(REPETITION, Priority::DEFAULT_DELAY)
                        .await?;
                }
            }
            answer = self.inquire(channel, &request).await;
        }
        answer
    }

    pub async fn attempt<Q: Request>(
        &self,
        channel: u32,
        request: impl FnOnce(ReplyPromise<Q::Reply>) -> Q,
    ) -> Result<Q::Reply, Fault>
    where
        Q::Reply: Clone + 'static,
    {
        let answered = self.inquire(channel, request).await;
        answered
            .map(|answered| answered.answer)
            .map_err(|fault| match fault.code {
                ErrorCode::BROKEN_PROMISE => {
                    let endpoint = self.channel(channel).endpoint();
                    self.network.failures().note_missing(endpoint);
                    LOST
                }
                _ => fault,
            })
    }
}

impl Drop for Interface {
    fn drop(&mut self) {
        let Place { contact, token } = self.place;
        self.network.release(contact.primary, token);
    }
}

pub struct Remote<Q> {
    interface: Interface,
    request: PhantomData<fn(Q)>,
}

impl<Q> Remote<Q> {
    pub fn at(network: &NativeNetwork, place: Place) -> Self {
        Self {
            interface: Interface::at(network, place),
            request: PhantomData,
        }
    }

    pub fn place(&self) -> Place {
        self.interface.place()
    }
}

impl<Q: Request> Remote<Q>
where
    Q::Reply: Clone + 'static,
{
    pub async fn ask(
        &self,
        request: impl FnOnce(ReplyPromise<Q::Reply>) -> Q,
    ) -> Result<Q::Reply, Fault> {
        self.inquire(request).await.map(|answered| answered.answer)
    }

    pub async fn inquire(
        &self,
        request: impl FnOnce(ReplyPromise<Q::Reply>) -> Q,
    ) -> Result<Answered<Q::Reply>, Fault> {
        self.interface.inquire(0, request).await
    }

    pub async fn insist(
        &self,
        request: impl Fn(ReplyPromise<Q::Reply>) -> Q,
    ) -> Result<Answered<Q::Reply>, Fault> {
        self.interface.insist(0, request).await
    }

    pub async fn attempt(
        &self,
        request: impl FnOnce(ReplyPromise<Q::Reply>) -> Q,
    ) -> Result<Q::Reply, Fault> {
        self.interface.attempt(0, request).await
    }
}

pub struct Caller<T: Identified + Value> {
    network: NativeNetwork,
    place: Option<Place>,
    reply: PhantomData<fn(T)>,
}

impl<T: Identified + Value> Caller<T> {
    fn send(&mut self, outcome: Result<T, ErrorCode>) {
        if let Some(place) = self.place.take() {
            place
                .send(&self.network, &outcome, Manner::Connected)
                .unwrap_or_default();
        }
    }

    pub fn answer(mut self, outcome: Result<T, ErrorCode>) {
        self.send(outcome);
    }

    pub fn withhold(mut self) {
        self.place = None;
    }

    pub fn relay(mut self, message: &Bytes) {
        if let Some(place) = self.place.take() {
            let relayed = place.forward(&self.network, message, Manner::Connected);
            relayed.unwrap_or_default();
        }
    }

    pub fn place(&self) -> Option<Place> {
        self.place
    }
}

impl<T: Identified + Value> Drop for Caller<T> {
    fn drop(&mut self) {
        self.send(Err(ErrorCode::BROKEN_PROMISE));
    }
}

pub struct Asked<Q: Request> {
    pub request: Q,
    pub caller: Caller<Q::Reply>,
}

struct Queue<Q: Request> {
    waiting: RefCell<VecDeque<Asked<Q>>>,
    arrived: Trigger,
}

struct RequestDesk<Q: Request> {
    network: NativeNetwork,
    queue: Rc<Queue<Q>>,
}

impl<Q: Request + 'static> Receiver for RequestDesk<Q> {
    fn audience(&self) -> Audience {
        Q::AUDIENCE
    }

    fn receive(&self, mail: Mail) -> Result<(), Fault> {
        let request: Q = read(mail.message)?;
        let place = Place {
            contact: mail.sender,
            token: request.reply().token(),
        };
        let caller = Caller {
            network: self.network.clone(),
            place: Some(place),
            reply: PhantomData,
        };
        let mut waiting = self.queue.waiting.borrow_mut();
        waiting.push_back(Asked { request, caller });
        drop(waiting);
        self.queue.arrived.fire();
        Ok(())
    }

    fn name(&self) -> &'static str {
        std::any::type_name::<Q>()
    }
}

pub struct Inbox<Q: Request> {
    post: Post,
    queue: Rc<Queue<Q>>,
}

impl<Q: Request + 'static> RequestDesk<Q> {
    fn new(network: &NativeNetwork) -> Self {
        Self {
            network: network.clone(),
            queue: Rc::new(Queue {
                waiting: RefCell::default(),
                arrived: Trigger::default(),
            }),
        }
    }
}

impl<Q: Request + 'static> Inbox<Q> {
    pub fn open(network: &NativeNetwork, priority: Priority) -> Self {
        let desk = RequestDesk::new(network);
        let token = network.station().random_id().as_stream();
        Self {
            queue: desk.queue.clone(),
            post: Post::open(network, token, desk, priority),
        }
    }

    pub fn well_known(
        network: &NativeNetwork,
        token: Uid,
        priority: Priority,
    ) -> Result<Self, Fault> {
        let desk = RequestDesk::new(network);
        Ok(Self {
            queue: desk.queue.clone(),
            post: Post::reserve(network, token, desk, priority)?,
        })
    }

    pub fn token(&self) -> Uid {
        self.post.token
    }

    pub async fn next(&self) -> Result<Asked<Q>, Fault> {
        let mut asked = self.queue.waiting.borrow_mut().pop_front();
        while asked.is_none() {
            self.queue.arrived.next().await?;
            asked = self.queue.waiting.borrow_mut().pop_front();
        }
        asked.ok_or(Fault::INTERNAL)
    }
}

pub struct Vacancy<Q: Request> {
    pub stream: Stream<ReceiverId>,
    network: NativeNetwork,
    queue: Rc<Queue<Q>>,
}

impl<Q: Request + 'static> Vacancy<Q> {
    pub fn new(network: &NativeNetwork, priority: Priority) -> Self {
        let desk = RequestDesk::new(network);
        Self {
            queue: desk.queue.clone(),
            stream: network.station().employ(desk, priority),
            network: network.clone(),
        }
    }

    pub fn at(self, token: Uid) -> Inbox<Q> {
        Inbox {
            post: Post {
                network: self.network,
                token,
                receiver: self.stream.receiver,
            },
            queue: self.queue,
        }
    }
}

struct Pile<M> {
    waiting: RefCell<VecDeque<M>>,
    arrived: Trigger,
}

struct NoticeDesk<M>(Rc<Pile<M>>);

impl<M: Identified + Member + 'static> Receiver for NoticeDesk<M> {
    fn audience(&self) -> Audience {
        Audience::Trusted
    }

    fn receive(&self, mail: Mail) -> Result<(), Fault> {
        let notice = read(mail.message)?;
        self.0.waiting.borrow_mut().push_back(notice);
        self.0.arrived.fire();
        Ok(())
    }

    fn name(&self) -> &'static str {
        std::any::type_name::<M>()
    }
}

impl<M> Default for Pile<M> {
    fn default() -> Self {
        Self {
            waiting: RefCell::default(),
            arrived: Trigger::default(),
        }
    }
}

pub struct NoticeVacancy<M> {
    pub stream: Stream<ReceiverId>,
    network: NativeNetwork,
    pile: Rc<Pile<M>>,
}

impl<M: Identified + Member + 'static> NoticeVacancy<M> {
    pub fn new(network: &NativeNetwork, priority: Priority) -> Self {
        let pile: Rc<Pile<M>> = Rc::default();
        let desk = NoticeDesk(pile.clone());
        Self {
            stream: network.station().employ(desk, priority),
            network: network.clone(),
            pile,
        }
    }

    pub fn at(self, token: Uid) -> Notices<M> {
        Notices {
            post: Post {
                network: self.network,
                token,
                receiver: self.stream.receiver,
            },
            pile: self.pile,
        }
    }
}

pub struct Notices<M> {
    post: Post,
    pile: Rc<Pile<M>>,
}

impl<M: Identified + Member + 'static> Notices<M> {
    pub fn open(network: &NativeNetwork, priority: Priority) -> Self {
        let pile: Rc<Pile<M>> = Rc::default();
        let token = network.station().random_id().as_stream();
        Self {
            post: Post::open(network, token, NoticeDesk(pile.clone()), priority),
            pile,
        }
    }

    pub fn token(&self) -> Uid {
        self.post.token
    }

    pub async fn next(&self) -> Result<M, Fault> {
        let mut notice = self.pile.waiting.borrow_mut().pop_front();
        while notice.is_none() {
            self.pile.arrived.next().await?;
            notice = self.pile.waiting.borrow_mut().pop_front();
        }
        notice.ok_or(Fault::INTERNAL)
    }
}

pub struct PingDesk(pub NativeNetwork);

impl Receiver for PingDesk {
    fn receive(&self, mail: Mail) -> Result<(), Fault> {
        let PingRequest { reply } = read(mail.message)?;
        let place = Place {
            contact: mail.sender,
            token: reply.token(),
        };
        place.send(&self.0, &Ok::<_, ErrorCode>(Void {}), Manner::Connected)
    }

    fn name(&self) -> &'static str {
        "PingRequest"
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Complaint {
    Missing,
    Forbidden,
}

pub struct ComplaintDesk {
    pub network: NativeNetwork,
    pub complaint: Complaint,
}

impl Receiver for ComplaintDesk {
    fn receive(&self, mail: Mail) -> Result<(), Fault> {
        let place = Place {
            contact: mail.sender,
            token: read(mail.message)?,
        };
        let failures = self.network.failures();
        match self.complaint {
            Complaint::Missing => failures.note_missing(place.endpoint()),
            Complaint::Forbidden => failures.note_forbidden(place.endpoint()),
        }
        Ok(())
    }

    fn name(&self) -> &'static str {
        "UID"
    }
}
