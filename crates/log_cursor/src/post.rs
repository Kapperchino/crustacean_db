use std::{convert::Infallible, future::ready, rc::Rc, task::Poll};

use crustacean_core::{
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::Operation,
    priority::Priority,
};
use futures::{
    FutureExt, TryFutureExt,
    future::{select_all, try_join},
    poll,
};

use crate::{
    crew::Crew,
    faults::WORKER_REMOVED,
    launched::{Launched, either},
    ledger::Popped,
    network::{Identity, LogNetwork, Request},
    router::{Answer, Outlet, Pops, Router, Upstream},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    Uninitialized,
    Recovering,
    FullyRecovered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listing {
    Listed,
    Unlisted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reign {
    pub recovery_count: u64,
    pub stage: Stage,
    pub listing: Listing,
}

impl Reign {
    pub fn pops(&self, recruited: u64) -> Pops {
        match self.stage {
            Stage::FullyRecovered if self.recovery_count >= recruited => Pops::Allowed,
            _ => Pops::Withheld,
        }
    }

    pub fn has_displaced(&self, recruited: u64) -> bool {
        let is_over = match self.stage {
            Stage::Uninitialized => false,
            Stage::Recovering => self.recovery_count > recruited,
            Stage::FullyRecovered => self.recovery_count >= recruited,
        };
        is_over && self.listing == Listing::Unlisted
    }
}

pub struct PeekCall<A> {
    pub request: Request,
    pub answer: A,
}

pub struct StreamCall<O> {
    pub request: Request,
    pub token: Identity,
    pub outlet: O,
}

pub struct PopCall<R> {
    pub tag: Tag,
    pub popped: Popped,
    pub receipt: R,
}

pub trait Receipt: 'static {
    fn acknowledge(&self);
}

pub trait Office: 'static {
    type Answer: Answer;
    type Outlet: Outlet;
    type Receipt: Receipt;

    fn reign(&self) -> Reign;
    fn next_reign(&self) -> Operation<()>;
    fn reconnect(&self) -> Result<(), Fault>;
    fn next_peek(&self) -> Operation<PeekCall<Self::Answer>>;
    fn next_stream(&self) -> Operation<StreamCall<Self::Outlet>>;
    fn next_pop(&self) -> Operation<PopCall<Self::Receipt>>;
}

enum Happening<O: Office> {
    Reign,
    Peek(PeekCall<O::Answer>),
    Stream(StreamCall<O::Outlet>),
    Pop(PopCall<O::Receipt>),
}

struct Vigil<O: Office> {
    reign: Operation<Happening<O>>,
    peek: Operation<Happening<O>>,
    stream: Operation<Happening<O>>,
    pop: Operation<Happening<O>>,
}

impl<O: Office> Vigil<O> {
    fn over(office: &O) -> Self {
        Self {
            reign: ready(Ok(Happening::Reign)).boxed_local(),
            peek: Self::peek(office),
            stream: Self::stream(office),
            pop: Self::pop(office),
        }
    }

    fn reign(office: &O) -> Operation<Happening<O>> {
        office
            .next_reign()
            .map_ok(|()| Happening::Reign)
            .boxed_local()
    }

    fn peek(office: &O) -> Operation<Happening<O>> {
        office.next_peek().map_ok(Happening::Peek).boxed_local()
    }

    fn stream(office: &O) -> Operation<Happening<O>> {
        office.next_stream().map_ok(Happening::Stream).boxed_local()
    }

    fn pop(office: &O) -> Operation<Happening<O>> {
        office.next_pop().map_ok(Happening::Pop).boxed_local()
    }

    async fn move_to_front(&mut self, office: &O) {
        self.reign = match poll!(&mut self.reign) {
            Poll::Ready(changed) => ready(changed).boxed_local(),
            Poll::Pending => Self::reign(office),
        };
    }

    async fn next(&mut self) -> Result<Happening<O>, Fault> {
        let watched = [
            &mut self.reign,
            &mut self.peek,
            &mut self.stream,
            &mut self.pop,
        ];
        let (happening, _, _) = select_all(watched).await;
        happening
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Appointment {
    pub tag: Tag,
    pub localities: usize,
    pub locality: Locality,
    pub start: Version,
    pub recovery_count: u64,
    pub refresh_interval: f64,
}

struct Departure<'a, H: LogNetwork> {
    host: &'a H,
    cause: Option<Fault>,
}

impl<'a, H: LogNetwork> Departure<'a, H> {
    fn from(host: &'a H) -> Self {
        Self {
            host,
            cause: Some(Fault::CANCELLED),
        }
    }

    fn conclude(mut self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        self.cause = outcome
            .err()
            .filter(|fault| [Fault::CANCELLED.code, WORKER_REMOVED].contains(&fault.code));
        match self.cause {
            Some(_) => Ok(()),
            None => outcome,
        }
    }
}

impl<H: LogNetwork> Drop for Departure<'_, H> {
    fn drop(&mut self) {
        if let Some(cause) = self.cause {
            self.host
                .report(Event::info(c"LogRouterTerminated").because(cause));
        }
    }
}

pub struct Post<H: LogNetwork, U: Upstream, O: Office> {
    host: H,
    router: Rc<Router<H, U>>,
    office: O,
    appointment: Appointment,
}

impl<H: LogNetwork, U: Upstream, O: Office> Post<H, U, O> {
    pub fn new(host: H, router: Rc<Router<H, U>>, office: O, appointment: Appointment) -> Rc<Self> {
        Rc::new(Self {
            host,
            router,
            office,
            appointment,
        })
    }

    pub async fn hold(self: Rc<Self>) -> Result<(), Fault> {
        self.report_start();
        let service = Launched::start(self.clone().attend());
        let departure = Departure::from(&self.host);
        let outcome = either(service.promised().boxed_local(), || {
            let removal = self.clone().await_removal();
            removal.map_ok(|never| match never {}).boxed_local()
        })
        .await;
        departure.conclude(outcome)
    }

    fn report_start(&self) {
        self.host.report(
            Event::info(c"LogRouterStart")
                .detail(c"Start", self.appointment.start.0)
                .detail(c"Tag", self.appointment.tag.to_string())
                .detail(c"Localities", self.appointment.localities as i64)
                .detail(c"Locality", i64::from(self.appointment.locality.0)),
        );
    }

    async fn attend(self: Rc<Self>) -> Result<(), Fault> {
        let crew = Crew::default();
        crew.enlist(self.router.clone().pull());
        crew.enlist(self.router.clone().expire_trackers());
        crew.enlist(self.clone().refresh_role().map_ok(|never| match never {}));
        try_join(self.serve(&crew), crew.failure())
            .await
            .map(|(never, ())| match never {})
    }

    async fn await_removal(self: Rc<Self>) -> Result<Infallible, Fault> {
        while !self
            .office
            .reign()
            .has_displaced(self.appointment.recovery_count)
        {
            self.office.next_reign().await?;
        }
        Err(Fault::genuine(WORKER_REMOVED))
    }

    async fn refresh_role(self: Rc<Self>) -> Result<Infallible, Fault> {
        loop {
            self.host
                .pause(self.appointment.refresh_interval, Priority::DEFAULT_DELAY)
                .await?;
            self.host.report(
                Event::info(c"Role")
                    .detail(c"Transition", "Refresh")
                    .detail(c"As", "LogRouter"),
            );
        }
    }

    async fn serve(&self, crew: &Crew) -> Result<Infallible, Fault> {
        let mut vigil = Vigil::over(&self.office);
        loop {
            vigil.move_to_front(&self.office).await;
            match vigil.next().await? {
                Happening::Reign => {
                    vigil.reign = Vigil::reign(&self.office);
                    self.follow_reign()?;
                }
                Happening::Peek(call) => {
                    crew.enlist(self.router.clone().serve(call.request, call.answer));
                    vigil.peek = Vigil::peek(&self.office);
                }
                Happening::Stream(call) => {
                    self.report_stream(&call);
                    crew.enlist(self.router.clone().stream(call.request, call.outlet));
                    vigil.stream = Vigil::stream(&self.office);
                }
                Happening::Pop(call) => {
                    let receipt = call.receipt;
                    let acknowledge = move || receipt.acknowledge();
                    crew.enlist(self.router.clone().pop(call.tag, call.popped, acknowledge));
                    vigil.pop = Vigil::pop(&self.office);
                }
            }
        }
    }

    fn follow_reign(&self) -> Result<(), Fault> {
        let reign = self.office.reign();
        self.router
            .allow(reign.pops(self.appointment.recovery_count));
        self.office.reconnect()
    }

    fn report_stream(&self, call: &StreamCall<O::Outlet>) {
        self.host.report(
            Event::new(Severity::Debug, c"LogRouterPeekStream")
                .detail(c"Tag", call.request.tag.to_string())
                .detail(c"Token", call.token),
        );
    }
}
