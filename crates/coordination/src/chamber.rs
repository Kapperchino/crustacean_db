use std::{cell::RefCell, collections::BTreeMap, pin::pin, rc::Rc};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    assertion::asserting,
    crew::Crew,
    event::{Event, Severity},
    fault::Fault,
    host::Host,
    tasks::checkpoint,
};
use futures::{
    Stream, StreamExt,
    channel::mpsc::{UnboundedSender, unbounded},
    future::{Either, select},
};

use crate::{
    ask::{Ask, Reply},
    election::{ElectionRequest, Forward},
    forwarding::Forwarding,
    leader::Leader,
    office::{Departure, Office},
    seat::{Seat, SeatSettings},
    store::{Presence, Store},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    AnyCluster,
    OwnCluster,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ChamberSettings {
    pub seat: SeatSettings,
    pub admission: Admission,
    pub forward_patience: f64,
}

pub enum Call<O: Office> {
    Mutability(Reply<bool>),
    Election(ElectionRequest<O>),
}

const FOREIGN: Fault = Fault::genuine(ErrorCode::WRONG_CONNECTION_FILE);

enum Reception {
    Local,
    Forwarded(Leader),
    Foreign,
}

type Seats<O> = Rc<RefCell<BTreeMap<Bytes, UnboundedSender<ElectionRequest<O>>>>>;

pub struct Chamber<O: Office, S: Store> {
    office: O,
    store: Rc<S>,
    settings: ChamberSettings,
    forwarding: RefCell<Forwarding>,
    seats: Seats<O>,
    crew: Crew,
}

struct Tenure<O: Office> {
    office: O,
    departure: Departure,
}

impl<O: Office> Tenure<O> {
    fn begin(office: O) -> Self {
        office.take_role();
        Self {
            office,
            departure: Departure::Cancelled,
        }
    }

    fn end(mut self, departure: Departure) {
        self.departure = departure;
    }
}

impl<O: Office> Drop for Tenure<O> {
    fn drop(&mut self) {
        self.office.leave_role(self.departure);
    }
}

impl<O: Office, S: Store> Chamber<O, S> {
    pub fn new(office: O, store: Rc<S>, settings: ChamberSettings) -> Rc<Self> {
        Rc::new(Self {
            office,
            store,
            settings,
            forwarding: RefCell::new(Forwarding::empty(settings.forward_patience)),
            seats: Rc::default(),
            crew: Crew::default(),
        })
    }

    pub async fn serve(
        self: Rc<Self>,
        mut calls: impl Stream<Item = Result<Call<O>, Fault>> + Unpin,
    ) -> Result<(), Fault> {
        match self.store.presence() {
            Presence::Absent => {}
            Presence::Present => self.recall().await?,
        }
        let forwarders = Crew::default();
        let mut failure = forwarders.failure();
        while let Either::Left((Some(call), _)) = select(calls.next(), &mut failure).await {
            match call? {
                Call::Mutability(reply) => {
                    reply.answer(self.settings.admission == Admission::AnyCluster);
                }
                Call::Election(request) => self.receive(request, &forwarders)?,
            }
            checkpoint().await;
        }
        failure.await
    }

    async fn recall(&self) -> Result<(), Fault> {
        let stored = Forwarding::stored(&*self.store, self.settings.forward_patience).await?;
        *self.forwarding.borrow_mut() = stored;
        Ok(())
    }

    fn receive(
        self: &Rc<Self>,
        request: ElectionRequest<O>,
        forwarders: &Crew,
    ) -> Result<(), Fault> {
        match (self.reception(&request), request) {
            (Reception::Forwarded(leader), request) => request.redirect(&self.office, leader),
            (Reception::Foreign, request) => request.refuse(FOREIGN),
            (Reception::Local, ElectionRequest::Forward(ask)) => {
                let connection = self.office.normalized(&ask.question.connection)?;
                forwarders.add(self.clone().record_forward(ask, connection));
            }
            (Reception::Local, request) => self.seat_request(request),
        }
        Ok(())
    }

    fn reception(&self, request: &ElectionRequest<O>) -> Reception {
        let forwarded = self
            .forwarding
            .borrow()
            .find(request.key(), self.office.host());
        match (forwarded, self.settings.admission) {
            (Some(leader), _) => Reception::Forwarded(leader),
            (None, Admission::AnyCluster) => Reception::Local,
            (None, Admission::OwnCluster) => self.reception_by_name(request),
        }
    }

    fn reception_by_name(&self, request: &ElectionRequest<O>) -> Reception {
        let name = request.key().split(|byte| *byte == b':').next();
        match name == Some(self.office.cluster_name().as_ref()) {
            true => Reception::Local,
            false => {
                let mut mismatch = Event::new(Severity::Warning, c"CCRMismatch")
                    .detail(c"RequestType", request.name().to_owned())
                    .detail(c"LocalCS", self.office.connection())
                    .detail(c"IncomingClusterKey", request.key());
                mismatch.details.extend(request.credentials(&self.office));
                self.office.host().report(mismatch);
                Reception::Foreign
            }
        }
    }

    async fn record_forward(
        self: Rc<Self>,
        ask: Ask<Forward, ()>,
        connection: Bytes,
    ) -> Result<(), Fault> {
        self.forwarding.borrow_mut().record(
            &ask.question.key,
            &connection,
            self.office.host().now(),
            &*self.store,
        )?;
        self.store.commit().await?;
        self.seat_request(ElectionRequest::Forward(ask));
        Ok(())
    }

    fn seat_request(&self, request: ElectionRequest<O>) {
        let known = self.seats.borrow().get(request.key()).cloned();
        let seat = known.unwrap_or_else(|| self.establish(request.key().clone()));
        drop(seat.unbounded_send(request));
    }

    fn establish(&self, key: Bytes) -> UnboundedSender<ElectionRequest<O>> {
        let (sender, requests) = unbounded();
        self.seats.borrow_mut().insert(key.clone(), sender.clone());
        let seat = Seat::new(self.office.clone(), key.clone(), self.settings.seat);
        let tenure = Tenure::begin(self.office.clone());
        let keeping = self.office.keep_role();
        let seats = self.seats.clone();
        self.crew.add(async move {
            let running = pin!(asserting(seat.run(requests)));
            let tenure = tenure;
            let departure = match select(running, keeping).await {
                Either::Left((Ok(()), _)) => Departure::Changed,
                Either::Left((Err(fault), _)) => Departure::Failed(fault),
                Either::Right((kept, _)) => {
                    kept.map_or_else(Departure::Failed, |()| Departure::Changed)
                }
            };
            tenure.end(departure);
            seats.borrow_mut().remove(&key);
            Ok(())
        });
        sender
    }
}
