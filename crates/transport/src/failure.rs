use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet, VecDeque},
    ops::RangeInclusive,
    rc::{Rc, Weak},
    time::Duration,
};

use crustacean_core::address::Address;
use crustacean_runtime::{
    event::{Event, Repetition, Severity},
    fault::Fault,
    host::{Host, Setting},
    priority::Priority,
    promise::{Promise, Promised},
    tasks::outlast,
};
use crustacean_wire::uid::Uid;
use futures::future::{Either, pending, select};

use crate::station::Availability;

const MOST_BREACHES: usize = 100_000;
const WELL_KNOWN: u64 = u64::MAX;
const OFTEN: Repetition = Repetition::OncePer(Duration::from_millis(100));

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Endpoint {
    pub address: Address,
    pub token: Uid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum Breach {
    Missing,
    Forbidden,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Endurance {
    pub seconds: f64,
    pub slope: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Turn {
    First,
    Rested,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Claim {
    Open,
    Called,
}

struct Round {
    claim: Cell<Claim>,
    waiting: Cell<usize>,
}

struct Waiter {
    turn: Cell<Turn>,
    answer: Promise<()>,
    round: Rc<Round>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Place {
    endpoint: Endpoint,
    arrival: u64,
}

impl Place {
    fn all_of(endpoint: Endpoint) -> RangeInclusive<Self> {
        Self::between(endpoint, endpoint)
    }

    fn all_at(address: Address) -> RangeInclusive<Self> {
        let endpoint = |half| Endpoint {
            address,
            token: Uid {
                first: half,
                second: half,
            },
        };
        Self::between(endpoint(u64::MIN), endpoint(u64::MAX))
    }

    fn between(first: Endpoint, last: Endpoint) -> RangeInclusive<Self> {
        let first = Self {
            endpoint: first,
            arrival: u64::MIN,
        };
        let last = Self {
            endpoint: last,
            arrival: u64::MAX,
        };
        first..=last
    }
}

type Line = VecDeque<Weak<Waiter>>;

struct Party {
    round: Rc<Round>,
    line: Line,
}

struct Lookout<H> {
    host: H,
    shortest_notice: f64,
    available: RefCell<BTreeSet<Address>>,
    breaches: RefCell<BTreeMap<Endpoint, Breach>>,
    arrivals: Cell<u64>,
    waiters: RefCell<BTreeMap<Place, Weak<Waiter>>>,
}

pub struct FailureMonitor<H>(Rc<Lookout<H>>);

impl<H> Clone for FailureMonitor<H> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

struct Wait<H: Host> {
    lookout: Rc<Lookout<H>>,
    place: Place,
    waiter: Rc<Waiter>,
}

impl<H: Host> Wait<H> {
    fn answer(&self) -> Promised<()> {
        self.waiter.answer.promised()
    }
}

impl<H: Host> Drop for Wait<H> {
    fn drop(&mut self) {
        self.lookout.waiters.borrow_mut().remove(&self.place);
        let Waiter { answer, round, .. } = &*self.waiter;
        let left = round.waiting.get() - 1;
        round.waiting.set(left);
        let is_cancelled = !answer.is_settled();
        if is_cancelled && left == 0 && round.claim.get() == Claim::Open {
            self.lookout.host.scrutinizes();
        }
    }
}

impl<H: Host> FailureMonitor<H> {
    pub fn new(host: H, own: Address, shortest_notice: f64) -> Self {
        Self(Rc::new(Lookout {
            host,
            shortest_notice,
            available: RefCell::new(BTreeSet::from([own])),
            breaches: RefCell::default(),
            arrivals: Cell::default(),
            waiters: RefCell::default(),
        }))
    }

    pub fn of_address(&self, address: Address) -> Availability {
        match self.0.available.borrow().contains(&address) {
            true => Availability::Available,
            false => Availability::Failed,
        }
    }

    pub fn of_endpoint(&self, endpoint: Endpoint) -> Availability {
        match self.breach(endpoint) {
            Some(_) => Availability::Failed,
            None => self.of_address(endpoint.address),
        }
    }

    pub fn breach(&self, endpoint: Endpoint) -> Option<Breach> {
        self.0.breaches.borrow().get(&endpoint).copied()
    }

    pub fn learn(&self, address: Address, availability: Availability) {
        let (is_news, kind) = match availability {
            Availability::Available => (
                self.0.available.borrow_mut().insert(address),
                c"NotifyAddressHealthy",
            ),
            Availability::Failed => (
                self.0.available.borrow_mut().remove(&address),
                c"NotifyAddressFailed",
            ),
        };
        if is_news {
            let news = Event::info(kind).unnamed().once_per_second();
            self.0
                .host
                .report(news.detail(c"Address", address.to_string()));
            self.wake(Place::all_at(address));
        }
    }

    pub fn note_disconnect(&self, address: Address) {
        self.wake(Place::all_at(address));
    }

    pub fn note_missing(&self, endpoint: Endpoint) {
        let Endpoint { address, token } = endpoint;
        let found = |kind| {
            let event = Event::info(kind).unnamed().once_per_second();
            event.detail(c"Address", address.to_string())
        };
        match token.first {
            WELL_KNOWN => self.0.host.report(
                found(c"WellKnownEndpointNotFound")
                    .detail(c"TokenFirst", token.first.to_string())
                    .detail(c"TokenSecond", token.second.to_string()),
            ),
            _ => {
                self.0
                    .host
                    .report(found(c"EndpointNotFound").detail(c"Token", token.abbreviated()));
                if address.is_public() {
                    self.make_room();
                    self.record(endpoint, Breach::Missing);
                }
                self.wake(Place::all_of(endpoint));
            }
        }
    }

    pub fn note_forbidden(&self, endpoint: Endpoint) {
        let severity = match self.0.host.setting() {
            Setting::Simulated => Severity::Alarm,
            Setting::Real => Severity::Error,
        };
        let tried = Event::new(severity, c"TriedAccessPrivateEndpoint").unnamed();
        self.0.host.report(
            tried
                .once_per_second()
                .detail(c"Address", endpoint.address.to_string())
                .detail(c"Token", endpoint.token.abbreviated()),
        );
        self.record(endpoint, Breach::Forbidden);
        self.wake(Place::all_of(endpoint));
    }

    fn make_room(&self) {
        let mut breaches = self.0.breaches.borrow_mut();
        if breaches.len() > MOST_BREACHES {
            let crowded = Event::new(Severity::Alarm, c"TooManyFailedEndpoints");
            self.0.host.report(crowded.unnamed().once_per_second());
            breaches.clear();
        }
    }

    fn record(&self, endpoint: Endpoint, breach: Breach) {
        let mut breaches = self.0.breaches.borrow_mut();
        breaches.entry(endpoint).or_insert(breach);
    }

    fn wake(&self, places: RangeInclusive<Place>) {
        let parties = self.leaving(places);
        parties
            .iter()
            .for_each(|party| party.round.claim.set(Claim::Called));
        parties
            .into_iter()
            .for_each(|party| Self::serve(self.0.host.clone(), party.line));
    }

    fn leaving(&self, places: RangeInclusive<Place>) -> Vec<Party> {
        let mut waiters = self.0.waiters.borrow_mut();
        let leaving = waiters.extract_if(places, |_, _| true);
        let leaving: Vec<Rc<Waiter>> = leaving.filter_map(|(_, waiter)| waiter.upgrade()).collect();
        leaving
            .chunk_by(|first, second| Rc::ptr_eq(&first.round, &second.round))
            .map(|party| Party {
                round: party[0].round.clone(),
                line: party.iter().map(Rc::downgrade).collect(),
            })
            .collect()
    }

    fn serve(host: H, mut line: Line) {
        while let Some(next) = line.pop_front() {
            if let Some(waiter) = next.upgrade() {
                match waiter.turn.replace(Turn::Rested) {
                    Turn::First if host.is_pressed(Priority::DEFAULT_YIELD) => {
                        line.push_front(next);
                        Self::serve_later(host.clone(), std::mem::take(&mut line));
                    }
                    Turn::First | Turn::Rested => waiter.answer.settle(Ok(())),
                }
            }
        }
    }

    fn serve_later(host: H, line: Line) {
        let rest = host.pause(0.0, host.priority());
        let server = host.clone();
        host.spawn(Box::pin(async move {
            if rest.await.is_ok() {
                Self::serve(server, line);
            }
        }));
    }

    fn round(&self, endpoint: Endpoint) -> Rc<Round> {
        let waiters = self.0.waiters.borrow();
        let mut company = waiters.range(Place::all_of(endpoint));
        let companion = company.find_map(|(_, waiter)| waiter.upgrade());
        companion.map_or_else(
            || {
                Rc::new(Round {
                    claim: Cell::new(Claim::Open),
                    waiting: Cell::new(0),
                })
            },
            |waiter| waiter.round.clone(),
        )
    }

    fn enter(&self, endpoint: Endpoint) -> Wait<H> {
        let round = self.round(endpoint);
        round.waiting.set(round.waiting.get() + 1);
        let place = Place {
            endpoint,
            arrival: self.0.arrivals.replace(self.0.arrivals.get() + 1),
        };
        let waiter = Rc::new(Waiter {
            turn: Cell::new(Turn::First),
            answer: Promise::default(),
            round,
        });
        let mut waiters = self.0.waiters.borrow_mut();
        waiters.insert(place, Rc::downgrade(&waiter));
        Wait {
            lookout: self.0.clone(),
            place,
            waiter,
        }
    }

    async fn triggered(&self, endpoint: Endpoint) -> Result<(), Fault> {
        let wait = self.enter(endpoint);
        wait.answer().await
    }

    pub async fn next_change(self, endpoint: Endpoint) -> Result<(), Fault> {
        match self.breach(endpoint) {
            Some(_) => pending().await,
            None => self.triggered(endpoint).await,
        }
    }

    pub async fn until_disconnected(self, endpoint: Endpoint) -> Result<(), Fault> {
        let reason = match (self.of_address(endpoint.address), self.breach(endpoint)) {
            (Availability::Failed, _) => Some("Disconnected"),
            (Availability::Available, Some(_)) => Some("EndpointFailed"),
            (Availability::Available, None) => None,
        };
        match reason {
            Some(reason) => {
                self.report_disconnected(endpoint, reason);
                Ok(())
            }
            None => self.triggered(endpoint).await,
        }
    }

    fn report_disconnected(&self, endpoint: Endpoint, reason: &'static str) {
        let repetition = match endpoint.token.first {
            WELL_KNOWN => Repetition::OncePerFiveSeconds,
            _ => OFTEN,
        };
        self.0.host.report(
            Event::info(c"AlreadyDisconnected")
                .unnamed()
                .repeated(repetition)
                .detail(c"Addr", endpoint.address.to_string())
                .detail(c"Reason", reason)
                .detail(c"Tok", endpoint.token.abbreviated()),
        );
    }

    pub async fn until(self, endpoint: Endpoint, wanted: Availability) -> Result<(), Fault> {
        match self.of_endpoint(endpoint) == wanted {
            true => Ok(()),
            false => self.change_to(endpoint, wanted).await,
        }
    }

    async fn change_to(&self, endpoint: Endpoint, wanted: Availability) -> Result<(), Fault> {
        let mut change = self.next_wait(endpoint);
        while self.of_endpoint(endpoint) != wanted {
            match &change {
                Some(wait) => wait.answer().await?,
                None => pending().await,
            }
            change = self.next_wait(endpoint);
        }
        outlast(change);
        Ok(())
    }

    fn next_wait(&self, endpoint: Endpoint) -> Option<Wait<H>> {
        let is_open = self.breach(endpoint).is_none();
        is_open.then(|| self.enter(endpoint))
    }

    pub async fn until_failed_for(
        self,
        endpoint: Endpoint,
        endurance: Endurance,
    ) -> Result<(), Fault> {
        let since = self.0.host.now();
        let mut standing = Availability::Available;
        while standing == Availability::Available {
            self.clone().until(endpoint, Availability::Failed).await?;
            standing = match self.breach(endpoint) {
                Some(_) => Availability::Failed,
                None => {
                    self.recovers(endpoint, self.patience(endurance, since))
                        .await?
                }
            };
        }
        Ok(())
    }

    fn patience(&self, Endurance { seconds, slope }: Endurance, since: f64) -> f64 {
        let lasted = self.0.host.now() - since;
        let patience = slope.mul_add(lasted, seconds) / (1.0 - slope);
        match patience < self.0.shortest_notice {
            true => 0.0,
            false => patience,
        }
    }

    async fn recovers(&self, endpoint: Endpoint, patience: f64) -> Result<Availability, Fault> {
        let recovered = self.clone().until(endpoint, Availability::Available);
        let host = &self.0.host;
        let elapsed = async { host.pause(patience, Priority::DEFAULT_DELAY).await };
        match select(Box::pin(recovered), Box::pin(elapsed)).await {
            Either::Left((recovered, _)) => recovered.map(|()| Availability::Available),
            Either::Right((elapsed, _)) => elapsed.map(|()| Availability::Failed),
        }
    }
}
