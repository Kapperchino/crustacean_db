use std::{
    cell::RefCell, cmp::Ordering, collections::HashMap, convert::Infallible, ffi::CStr, rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Odds, Operation, Site},
    priority::Priority,
};
use futures::future::{Either, select};

pub const WAITER_BYTES: i64 = 1360;
const WATCHER_BYTES: i64 = 8 + 168 + 1136;

const EXPIRED_READ: Site = Site {
    component: "storage server watch",
    number: 1,
};
const IDLE_ROUND: Site = Site {
    component: "storage server watch",
    number: 2,
};
const ENDLESS_WAIT: Site = Site {
    component: "storage server watch",
    number: 3,
};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Subject {
    pub tenant: i64,
    pub key: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claim {
    pub subject: Subject,
    pub value: Option<Bytes>,
    pub version: Version,
}

pub trait Signal {
    fn is_settled(&self) -> bool;
    fn fire(&self, version: Version);
    fn cancel(&self);
}

struct Watched<S> {
    claim: Claim,
    signal: Rc<S>,
    crowd: Rc<()>,
}

pub struct Registry<S> {
    watched: RefCell<HashMap<Subject, Watched<S>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Unwatched,
    Shared,
    Renewed,
    Superseding,
    Superseded(Version),
    Disputed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    Waited,
    Late,
}

pub struct Seat {
    _crowd: Option<Rc<()>>,
}

impl<S> Default for Registry<S> {
    fn default() -> Self {
        Self {
            watched: RefCell::default(),
        }
    }
}

impl<S: Signal> Registry<S> {
    pub fn clear(&self) {
        drop(self.watched.take());
    }

    pub fn judge(&self, claim: &Claim) -> Verdict {
        let watched = self.watched.borrow();
        match watched.get(&claim.subject).map(|watched| &watched.claim) {
            None => Verdict::Unwatched,
            Some(known) => match (
                known.value == claim.value,
                claim.version.cmp(&known.version),
            ) {
                (true, Ordering::Greater) => Verdict::Renewed,
                (true, _) => Verdict::Shared,
                (false, Ordering::Greater) => Verdict::Superseding,
                (false, Ordering::Less) => Verdict::Superseded(known.version),
                (false, Ordering::Equal) => Verdict::Disputed,
            },
        }
    }

    pub fn open(&self, claim: Claim, signal: S) -> Rc<S> {
        let signal = Rc::new(signal);
        self.watched.borrow_mut().insert(
            claim.subject.clone(),
            Watched {
                claim,
                signal: Rc::clone(&signal),
                crowd: Rc::default(),
            },
        );
        signal
    }

    pub fn renew(&self, claim: &Claim) {
        if let Some(watched) = self.watched.borrow_mut().get_mut(&claim.subject) {
            watched.claim.version = claim.version;
        }
    }

    pub fn signal(&self, subject: &Subject) -> Option<Rc<S>> {
        self.watched
            .borrow()
            .get(subject)
            .map(|watched| Rc::clone(&watched.signal))
    }

    pub fn claim_of(&self, subject: &Subject) -> Option<Claim> {
        self.watched
            .borrow()
            .get(subject)
            .map(|watched| watched.claim.clone())
    }

    fn claim(&self, subject: &Subject) -> Result<Claim, Fault> {
        self.claim_of(subject)
            .ok_or_else(|| Fault::violated("a watcher ends with its watch"))
    }

    pub fn supersede(&self, subject: &Subject, version: Version) {
        let watched = self.watched.borrow_mut().remove(subject);
        if let Some(Watched { signal, .. }) = watched {
            signal.fire(version);
            signal.cancel();
        }
    }

    pub fn sit(&self, subject: &Subject) -> Seat {
        let watched = self.watched.borrow();
        Seat {
            _crowd: watched
                .get(subject)
                .map(|watched| Rc::clone(&watched.crowd)),
        }
    }

    pub fn stand(&self, subject: &Subject, standing: Standing) {
        let is_last = self
            .watched
            .borrow()
            .get(subject)
            .is_some_and(|watched| Rc::strong_count(&watched.crowd) == 2);
        if let (true, Standing::Waited) = (is_last, standing) {
            let watched = self.watched.borrow_mut().remove(subject);
            watched.iter().for_each(|watched| watched.signal.cancel());
        }
    }
}

pub trait Gate: 'static {
    fn open(&self);
    fn asked(&self) -> Operation<()>;
    fn admit(&self);
}

pub async fn guard(gate: impl Gate) -> Result<Infallible, Fault> {
    gate.open();
    loop {
        gate.asked().await?;
        gate.admit();
    }
}

pub trait Arrival: 'static {
    fn admitted(&self) -> Operation<()>;
    fn enter_tenant(&self) -> Result<(), Fault>;
    fn hand_over(&self);
    fn refuse(&self, fault: Fault) -> Result<(), Fault>;
}

pub async fn arrive(arrival: impl Arrival) -> Result<(), Fault> {
    let entered = async {
        arrival.admitted().await?;
        arrival.enter_tenant()
    };
    entered
        .await
        .map(|()| arrival.hand_over())
        .or_else(|fault| arrival.refuse(fault))
}

pub trait Desk: 'static {
    type Signal: Signal;

    fn registry(&self) -> &Registry<Self::Signal>;
    fn asked(&self) -> Operation<()>;
    fn claim(&self) -> Claim;
    fn enter(&self);
    fn signal(&self) -> Self::Signal;
    fn relabel(&self, signal: &Self::Signal);
    fn watch(&self, signal: &Self::Signal);
    fn wait(&self, signal: &Self::Signal);
    fn answer(&self, version: Version);
    fn latest(&self) -> Version;
    fn look(&self, signal: Option<&Self::Signal>, latest: Version) -> Operation<()>;
    fn found(&self) -> Option<Bytes>;
    fn refuse(&self, fault: Fault) -> Result<(), Fault>;
}

pub async fn serve(desk: impl Desk) -> Result<Infallible, Fault> {
    loop {
        desk.asked().await?;
        let claim = desk.claim();
        desk.enter();
        match desk.registry().judge(&claim) {
            Verdict::Unwatched => open(&desk, claim),
            Verdict::Shared => join(&desk, &claim),
            Verdict::Renewed => {
                desk.registry().renew(&claim);
                desk.registry()
                    .signal(&claim.subject)
                    .iter()
                    .for_each(|signal| desk.relabel(signal));
                join(&desk, &claim);
            }
            Verdict::Superseding => {
                desk.registry().supersede(&claim.subject, claim.version);
                open(&desk, claim);
            }
            Verdict::Superseded(version) => desk.answer(version),
            Verdict::Disputed => while let Dispute::Open = settle(&desk, &claim).await? {},
        }
    }
}

fn open(desk: &impl Desk, claim: Claim) {
    let signal = desk.registry().open(claim, desk.signal());
    desk.watch(&signal);
    desk.wait(&signal);
}

fn join<D: Desk>(desk: &D, claim: &Claim) {
    desk.registry()
        .signal(&claim.subject)
        .iter()
        .for_each(|signal| desk.wait(signal));
}

enum Dispute {
    Open,
    Settled,
}

async fn settle(desk: &impl Desk, claim: &Claim) -> Result<Dispute, Fault> {
    let latest = desk.latest();
    let signal = desk.registry().signal(&claim.subject);
    match desk.look(signal.as_deref(), latest).await {
        Ok(()) => {
            decide(desk, claim, latest);
            Ok(Dispute::Settled)
        }
        Err(fault) if fault.code == ErrorCode::TRANSACTION_TOO_OLD => Ok(Dispute::Open),
        Err(fault) => desk.refuse(fault).map(|()| Dispute::Settled),
    }
}

fn decide(desk: &impl Desk, claim: &Claim, latest: Version) {
    let found = desk.found();
    let registry = desk.registry();
    if registry
        .claim_of(&claim.subject)
        .is_some_and(|known| known.value != found)
    {
        registry.supersede(&claim.subject, claim.version);
    }
    match found == claim.value {
        true => open(desk, claim.clone()),
        false => desk.answer(latest),
    }
}

pub trait Watcher: 'static {
    type Host: Host;
    type Signal: Signal;

    fn host(&self) -> &Self::Host;
    fn registry(&self) -> &Registry<Self::Signal>;
    fn subject(&self) -> &Subject;
    fn mark(&self, stage: &'static CStr);
    fn admitted(&self, version: Version) -> Operation<()>;
    fn written(&self) -> Version;
    fn listen(&self);
    fn check_tenant(&self) -> Result<(), Fault>;
    fn latest(&self) -> Version;
    fn look(&self, latest: Version) -> Operation<()>;
    fn examine(&self) -> Result<(), Fault>;
    fn report(&self, latest: Version);
    fn found(&self) -> Option<Bytes>;
    fn has_room(&self) -> bool;
    fn occupy(&self, bytes: i64);
    fn listen_for_version(&self, version: Version);
    fn listen_briefly(&self);
    fn changed(&self) -> Operation<()>;
    fn reaching(&self, version: Version) -> Operation<()>;
}

enum Sight {
    Changed(Version),
    Same,
}

struct Occupied<'a, W: Watcher> {
    watcher: &'a W,
    bytes: i64,
}

impl<'a, W: Watcher> Occupied<'a, W> {
    fn new(watcher: &'a W, bytes: i64) -> Self {
        watcher.occupy(bytes);
        Self { watcher, bytes }
    }
}

impl<W: Watcher> Drop for Occupied<'_, W> {
    fn drop(&mut self) {
        self.watcher.occupy(-self.bytes);
    }
}

pub async fn watch(watcher: impl Watcher) -> Result<Version, Fault> {
    watcher.mark(c"watchValueSendReply.Before");
    let claimed = watcher.registry().claim(watcher.subject())?.version;
    watcher.admitted(claimed).await?;
    watcher.mark(c"watchValueSendReply.AfterVersion");
    let least = watcher.written();
    watcher.listen();
    let mut sight = look_and_wait(&watcher, least).await?;
    while let Sight::Same = sight {
        watcher.listen();
        watcher.reaching(watcher.written()).await?;
        sight = look_and_wait(&watcher, least).await?;
    }
    match sight {
        Sight::Changed(version) => Ok(version),
        Sight::Same => Err(Fault::violated("a watch ends with a change")),
    }
}

async fn look_and_wait(watcher: &impl Watcher, least: Version) -> Result<Sight, Fault> {
    let sight = look(watcher, least).await;
    match sight {
        Err(fault) if fault.code == ErrorCode::TRANSACTION_TOO_OLD => Ok(Sight::Same),
        sight => sight,
    }
}

async fn look(watcher: &impl Watcher, least: Version) -> Result<Sight, Fault> {
    watcher.check_tenant()?;
    let latest = watcher.latest();
    watcher.look(latest).await?;
    watcher.examine()?;
    let host = watcher.host();
    (!host.misbehaves(EXPIRED_READ, Odds::Usual))
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::TRANSACTION_TOO_OLD))?;
    watcher.report(latest);
    watcher.mark(c"watchValueSendReply.AfterRead");
    let claim = watcher.registry().claim(watcher.subject())?;
    match watcher.found() != claim.value && latest >= claim.version {
        true => Ok(Sight::Changed(latest)),
        false => wait_for_change(watcher, &claim, latest, least)
            .await
            .map(|()| Sight::Same),
    }
}

async fn wait_for_change(
    watcher: &impl Watcher,
    claim: &Claim,
    latest: Version,
    least: Version,
) -> Result<(), Fault> {
    watcher
        .has_room()
        .then_some(())
        .ok_or(Fault::genuine(ErrorCode::WATCH_CANCELLED))?;
    let content = 2 * claim.subject.key.len() + claim.value.as_ref().map_or(0, Bytes::len);
    let _occupied = Occupied::new(watcher, content as i64 + WATCHER_BYTES);
    if latest < least {
        watcher.listen_for_version(least);
    }
    if watcher.host().misbehaves(IDLE_ROUND, Odds::Usual) {
        watcher.listen_briefly();
    }
    watcher.changed().await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Traffic {
    Recent,
    Quiet,
}

pub trait Waiter: 'static {
    type Host: Host;
    type Signal: Signal;

    fn host(&self) -> &Self::Host;
    fn registry(&self) -> &Registry<Self::Signal>;
    fn subject(&self) -> &Subject;
    fn count(&self);
    fn occupy(&self, bytes: i64);
    fn leave(&self);
    fn is_settled(&self) -> bool;
    fn fired(&self) -> Operation<Version>;
    fn traffic(&self) -> Traffic;
    fn patience(&self, traffic: Traffic) -> f64;
    fn traffic_changed(&self) -> Operation<()>;
    fn answer(&self, version: Version);
    fn expire(&self);
    fn refuse(&self, fault: Fault) -> Result<(), Fault>;
}

enum End {
    Fired(Version),
    Expired,
    Another,
}

struct Waiting<W: Waiter> {
    waiter: W,
    standing: Standing,
    seat: Option<Seat>,
}

pub async fn wait(waiter: impl Waiter) -> Result<(), Fault> {
    let since = waiter.host().now();
    waiter.count();
    waiter.occupy(WAITER_BYTES);
    let mut waiting = Waiting {
        standing: match waiter.is_settled() {
            true => Standing::Late,
            false => Standing::Waited,
        },
        seat: Some(waiter.registry().sit(waiter.subject())),
        waiter,
    };
    let mut end = next_end(&waiting.waiter, since).await;
    while let Ok(End::Another) = end {
        end = next_end(&waiting.waiter, since).await;
    }
    match end {
        Ok(End::Fired(version)) => {
            waiting.waiter.answer(version);
            waiting.settle();
            Ok(())
        }
        Ok(End::Expired | End::Another) => {
            waiting.waiter.expire();
            waiting.settle();
            Ok(())
        }
        Err(fault) => {
            waiting.settle();
            waiting.waiter.refuse(fault)
        }
    }
}

async fn next_end(waiter: &impl Waiter, since: f64) -> Result<End, Fault> {
    let host = waiter.host();
    let traffic = waiter.traffic();
    let is_endless = traffic == Traffic::Recent && host.misbehaves(ENDLESS_WAIT, Odds::Usual);
    let left = (waiter.patience(traffic) - (host.now() - since)).max(0.0);
    let expired = Box::pin(async {
        match is_endless {
            true => std::future::pending().await,
            false => host.pause(left, Priority::DEFAULT_DELAY).await,
        }
    });
    let changed = Box::pin(async { waiter.traffic_changed().await });
    match select(waiter.fired(), select(expired, changed)).await {
        Either::Left((fired, _)) => fired.map(End::Fired),
        Either::Right((Either::Left((expired, _)), _)) => expired.map(|()| End::Expired),
        Either::Right((Either::Right((changed, _)), _)) => changed.map(|()| End::Another),
    }
}

impl<W: Waiter> Waiting<W> {
    fn settle(&mut self) {
        if let Some(seat) = self.seat.take() {
            let waiter = &self.waiter;
            waiter.registry().stand(waiter.subject(), self.standing);
            waiter.leave();
            waiter.occupy(-WAITER_BYTES);
            drop(seat);
        }
    }
}

impl<W: Waiter> Drop for Waiting<W> {
    fn drop(&mut self) {
        self.settle();
    }
}
