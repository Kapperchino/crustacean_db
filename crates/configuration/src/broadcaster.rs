use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::{Rc, Weak},
};

use bytes::Bytes;
use crustacean_coordination::identity::Identity;
use crustacean_core::version::Version;
use crustacean_runtime::{
    assertion::asserting,
    crew::Crew,
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    promise::{Promise, Promised},
};
use futures::{
    TryFutureExt,
    future::{select, try_join_all},
};

use crate::{
    archive::Enrolment,
    enrolment::{Readiness, Registration},
    follower::Snapshot,
    followers::{Listener, News, Origin, Reading},
    ledger::{Ledger, Report},
    mutation::{Annotation, Change, Mutation, Versioned},
    newsroom::{Client, Newsroom, Predecessors, Push, Role, Subscription},
    paxos::{Pace, PaxosConsumer},
    registrar::{Gate, Registrar, Welcome},
    simple::SimpleConsumer,
};

const NOTHING: Version = Version(-1);

pub enum Feed<N: Newsroom> {
    Quorum(N::Followers),
    Single(N::Source),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Electorate {
    pub members: usize,
    pub coordinators: u64,
    pub pace: Pace,
}

struct Reporter<N: Newsroom>(Weak<Desk<N>>);

enum Press<N: Newsroom> {
    Quorum(Rc<PaxosConsumer<N::Followers, Reporter<N>>>),
    Single(Rc<SimpleConsumer<N::Source, Reporter<N>>>),
}

struct Subscriber<C> {
    client: C,
    details: Subscription,
    seen: Cell<Version>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Inheritance {
    Own,
    Foreign,
}

struct Handover {
    finished: Promised<()>,
    _reading: Crew,
    inheritance: Inheritance,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Briefing {
    Complete,
    Blank,
}

impl Briefing {
    fn flag(self) -> i64 {
        i64::from(self == Self::Complete)
    }
}

struct Watch {
    ended: Promised<()>,
    _crew: Crew,
}

struct Consumption {
    ended: Promised<()>,
    _crew: Crew,
}

struct Desk<N: Newsroom> {
    newsroom: N,
    electorate: Electorate,
    press: Press<N>,
    ledger: RefCell<Ledger>,
    registrar: RefCell<Registrar>,
    admission: RefCell<Promise<()>>,
    most_advanced: Cell<Version>,
    subscribers: RefCell<BTreeMap<Identity, Rc<Subscriber<N::Client>>>>,
    watches: RefCell<BTreeMap<Identity, Watch>>,
    registrations: RefCell<BTreeMap<Bytes, Crew>>,
    pushes: Crew,
    consumption: RefCell<Option<Consumption>>,
    trouble: Promise<()>,
    handover: RefCell<Option<Handover>>,
}

pub struct Broadcaster<N: Newsroom>(Rc<Desk<N>>);

impl<N: Newsroom> Broadcaster<N> {
    pub fn new(newsroom: N, feed: Feed<N>, electorate: Electorate) -> Self {
        Self(Rc::new_cyclic(|desk| {
            let reporter = Reporter(desk.clone());
            let press = match feed {
                Feed::Quorum(followers) => Press::Quorum(PaxosConsumer::new(
                    followers,
                    reporter,
                    electorate.pace,
                    Origin::CurrentCoordinators,
                )),
                Feed::Single(source) => {
                    Press::Single(SimpleConsumer::new(source, reporter, electorate.pace))
                }
            };
            Desk {
                newsroom,
                electorate,
                press,
                ledger: RefCell::default(),
                registrar: RefCell::new(Registrar::new(electorate.members)),
                admission: RefCell::default(),
                most_advanced: Cell::new(NOTHING),
                subscribers: RefCell::default(),
                watches: RefCell::default(),
                registrations: RefCell::default(),
                pushes: Crew::default(),
                consumption: RefCell::default(),
                trouble: Promise::default(),
                handover: RefCell::default(),
            }
        }))
    }

    pub fn register(
        &self,
        client: N::Client,
        details: Subscription,
    ) -> impl Future<Output = Result<(), Fault>> + use<N> {
        let seen = Cell::new(details.seen);
        self.0.clone().register(Rc::new(Subscriber {
            client,
            details,
            seen,
        }))
    }

    pub fn report(&self) -> Report {
        self.0.ledger.borrow().report()
    }

    pub fn extend(&self, news: &News<'_>, readers: Vec<Bytes>) {
        self.0.extend(news, readers);
    }

    pub fn compact(&self, version: Version) {
        self.0.ledger.borrow_mut().compact(version);
    }

    pub fn failure(&self) -> impl Future<Output = Result<(), Fault>> + use<N> {
        let consumption = self.0.consumption.borrow();
        let ended = consumption
            .as_ref()
            .map_or_else(Promised::never, |consumption| consumption.ended.clone());
        let trouble = self.0.trouble.promised();
        async move { select(ended, trouble).await.factor_first().0 }
    }

    pub fn departure(&self, client: Identity) -> Option<Promised<()>> {
        let watches = self.0.watches.borrow();
        watches.get(&client).map(|watch| watch.ended.clone())
    }
}

impl<N: Newsroom> Drop for Broadcaster<N> {
    fn drop(&mut self) {
        self.0.close();
    }
}

impl<N: Newsroom> Listener for Reporter<N> {
    fn adopt(&self, reading: Reading) {
        self.0
            .upgrade()
            .into_iter()
            .for_each(|desk| desk.adopt(reading.clone()));
    }

    fn extend(&self, news: News<'_>, readers: Vec<Bytes>) {
        self.0
            .upgrade()
            .into_iter()
            .for_each(|desk| desk.extend(&news, readers.clone()));
    }

    fn confirm(&self, readers: Vec<Bytes>) {
        self.0
            .upgrade()
            .into_iter()
            .for_each(|desk| desk.recognise(readers.clone()));
    }

    fn compact(&self, version: Version) {
        self.0
            .upgrade()
            .into_iter()
            .for_each(|desk| desk.ledger.borrow_mut().compact(version));
    }
}

impl<N: Newsroom> Desk<N> {
    async fn register(self: Rc<Self>, subscriber: Rc<Subscriber<N::Client>>) -> Result<(), Fault> {
        let is_known = self
            .subscribers
            .borrow()
            .contains_key(&subscriber.details.identity);
        match is_known {
            true => Ok(()),
            false => self.welcome(subscriber).await,
        }
    }

    async fn welcome(self: Rc<Self>, subscriber: Rc<Subscriber<N::Client>>) -> Result<(), Fault> {
        let details = &subscriber.details;
        let latest = self.latest();
        self.host().report(
            Event::new(Severity::Debug, c"ConfigBroadcasterRegisteringWorker")
                .detail(c"ClientID", details.identity.label())
                .detail(c"MostRecentVersion", latest.0)
                .detail(
                    c"IsCoordinator",
                    i64::from(details.role == Role::Coordinator),
                ),
        );
        if details.role == Role::Coordinator {
            self.start_admission(&subscriber);
        }
        self.push_snapshot(&subscriber, latest).await?;
        self.subscribe(subscriber);
        Ok(())
    }

    fn start_admission(self: &Rc<Self>, subscriber: &Rc<Subscriber<N::Client>>) {
        let crew = Crew::default();
        let admission = self.clone().admit(subscriber.clone());
        drop(crew.launch(admission));
        let address = subscriber.client.address();
        let former = self.registrations.borrow_mut().insert(address, crew);
        drop(former);
    }

    fn subscribe(self: &Rc<Self>, subscriber: Rc<Subscriber<N::Client>>) {
        let identity = subscriber.details.identity;
        let is_new = !self.subscribers.borrow().contains_key(&identity);
        if is_new {
            self.newsroom.fresh_identity();
        }
        let crew = Crew::default();
        let former = self
            .subscribers
            .borrow_mut()
            .insert(identity, subscriber.clone());
        drop(former);
        let address = subscriber.client.address();
        let watch = Watch {
            ended: crew.launch(self.clone().watch(subscriber, address)),
            _crew: crew,
        };
        let former = self.watches.borrow_mut().insert(identity, watch);
        drop(former);
    }

    async fn watch(
        self: Rc<Self>,
        subscriber: Rc<Subscriber<N::Client>>,
        address: Bytes,
    ) -> Result<(), Fault> {
        subscriber.client.death().await?;
        let Subscription { identity, role, .. } = &subscriber.details;
        self.host().report({
            let registrar = self.registrar.borrow();
            Event::new(Severity::Debug, c"ConfigBroadcastClientDied")
                .detail(c"ClientID", identity.label())
                .detail(c"Address", &address)
                .detail(
                    c"IsUnregistered",
                    i64::from(registrar.is_stranger(&address)),
                )
                .detail(c"IsActive", i64::from(registrar.is_active(&address)))
        });
        let departed = self.subscribers.borrow_mut().remove(identity);
        drop(departed);
        let finished = self.watches.borrow_mut().remove(identity);
        drop(finished);
        if *role == Role::Coordinator {
            self.registrar.borrow_mut().depart(&address);
            self.turn_gate();
        }
        Ok(())
    }

    async fn admit(self: Rc<Self>, subscriber: Rc<Subscriber<N::Client>>) -> Result<(), Fault> {
        match &self.press {
            Press::Single(_) => {
                self.start_consumption();
                let blank = blank(0);
                subscriber.client.prepare(&blank).await
            }
            Press::Quorum(consumer) => self.clone().vet(consumer, &subscriber).await,
        }
    }

    async fn vet(
        self: Rc<Self>,
        consumer: &PaxosConsumer<N::Followers, Reporter<N>>,
        subscriber: &Subscriber<N::Client>,
    ) -> Result<(), Fault> {
        let address = &subscriber.client.address();
        let registration = subscriber.client.registration().await?;
        self.note_registration(address, registration);
        self.registrar
            .borrow_mut()
            .admit(address, registration.enrolment);
        self.turn_gate();
        if let Some(turn) = self.host().give_way(Priority::DEFAULT_YIELD) {
            turn.await?;
        }
        self.inherit().await?;
        let briefing = self.briefing_for(registration);
        self.host().report(
            Event::info(c"ConfigBroadcasterRegisterNodeDetermineEligibility")
                .detail(c"Registered", registered_flag(registration))
                .detail(c"SendSnapshot", briefing.flag()),
        );
        let is_stranger = registration.enrolment == Enrolment::Unregistered;
        if is_stranger && briefing == Briefing::Blank {
            let admission = self.admission.borrow().promised();
            admission.await?;
        }
        let has_knobs = !self.ledger.borrow().snapshot().0.is_empty();
        let briefing = match registration.enrolment {
            Enrolment::Unregistered if has_knobs => Briefing::Complete,
            _ => briefing,
        };
        self.prepare(subscriber, briefing).await?;
        let is_consuming = self.consumption.borrow().is_some();
        if !is_consuming {
            self.brief(consumer, briefing);
            self.start_consumption();
        }
        Ok(())
    }

    fn note_registration(&self, address: &Bytes, registration: Registration) {
        self.most_advanced
            .set(self.most_advanced.get().max(registration.seen));
        let welcome = self.registrar.borrow().welcome();
        self.host().report(
            Event::info(c"ConfigBroadcasterRegisterNodeReceivedRegistrationReply")
                .detail(c"Address", address)
                .detail(c"Registered", registered_flag(registration))
                .detail(
                    c"DisallowUnregistered",
                    i64::from(welcome == Welcome::Withdrawn),
                )
                .detail(c"LastSeenVersion", registration.seen.0),
        );
    }

    async fn inherit(self: &Rc<Self>) -> Result<(), Fault> {
        let predecessors = self.newsroom.previous_coordinators().await?;
        let has_started = self.handover.borrow().is_some();
        let label = predecessors.as_ref().map_or_else(
            || "[not set]".to_owned(),
            |previous| previous.connection.escape_ascii().to_string(),
        );
        self.host().report(
            Event::info(c"ConfigBroadcasterRegisterNodeReadPreviousCoordinators")
                .detail(c"PreviousCoordinators", label)
                .detail(c"HasStartedConsumer", i64::from(has_started)),
        );
        match predecessors {
            Some(predecessors) => self.take_over(&predecessors).await,
            None => Ok(()),
        }
    }

    async fn take_over(self: &Rc<Self>, predecessors: &Predecessors) -> Result<(), Fault> {
        let has_started = self.handover.borrow().is_some();
        if !has_started {
            let handover = self.handover_from(predecessors)?;
            *self.handover.borrow_mut() = Some(handover);
        }
        let finished = self
            .handover
            .borrow()
            .as_ref()
            .map(|handover| handover.finished.clone());
        finished
            .ok_or_else(|| Fault::violated("the handover has started"))?
            .await
    }

    fn handover_from(self: &Rc<Self>, predecessors: &Predecessors) -> Result<Handover, Fault> {
        let reading = Crew::default();
        match predecessors.coordinators == self.electorate.coordinators {
            true => Ok(Handover {
                finished: Promised::settled(Ok(())),
                _reading: reading,
                inheritance: Inheritance::Own,
            }),
            false => {
                let followers = self.newsroom.followers_of(&predecessors.connection)?;
                self.host().report(Event::info(
                    c"ConfigBroadcasterRegisterNodeStartingConsumer",
                ));
                let consumer = PaxosConsumer::new(
                    followers,
                    Reporter(Rc::downgrade(self)),
                    self.electorate.pace,
                    Origin::PreviousCoordinators,
                );
                Ok(Handover {
                    finished: reading.launch(async move { consumer.read().await }),
                    _reading: reading,
                    inheritance: Inheritance::Foreign,
                })
            }
        }
    }

    fn inheritance(&self) -> Option<Inheritance> {
        self.handover
            .borrow()
            .as_ref()
            .map(|handover| handover.inheritance)
    }

    fn briefing_for(&self, registration: Registration) -> Briefing {
        let latest = self.latest();
        let would_lose_commits =
            self.most_advanced.get() > latest && self.registrar.borrow().is_established();
        let is_current = registration.seen <= latest && !would_lose_commits;
        match self.inheritance() {
            Some(Inheritance::Foreign) if is_current => Briefing::Complete,
            _ => Briefing::Blank,
        }
    }

    async fn prepare(
        &self,
        subscriber: &Subscriber<N::Client>,
        briefing: Briefing,
    ) -> Result<(), Fault> {
        let readiness = {
            let ledger = self.ledger.borrow();
            self.host().report(
                Event::info(c"ConfigBroadcasterRegisterNodeSendingReadyRequest")
                    .detail(c"ConfigNodeAddress", subscriber.client.address())
                    .detail(c"SendSnapshot", briefing.flag())
                    .detail(c"SnapshotVersion", ledger.latest().0)
                    .detail(c"SnapshotSize", ledger.snapshot().0.len())
                    .detail(c"LargestLiveVersion", ledger.live().0),
            );
            match briefing {
                Briefing::Complete => Readiness {
                    coordinators: self.electorate.coordinators,
                    snapshot: ledger.snapshot().clone(),
                    version: ledger.latest(),
                    live: ledger.live().max(ledger.latest()),
                },
                Briefing::Blank => blank(self.electorate.coordinators),
            }
        };
        subscriber.client.prepare(&readiness).await
    }

    fn brief(&self, consumer: &PaxosConsumer<N::Followers, Reporter<N>>, briefing: Briefing) {
        match briefing {
            Briefing::Complete => consumer.overrule_zero(),
            Briefing::Blank => {}
        }
    }

    fn start_consumption(&self) {
        let crew = Crew::default();
        let ended = match &self.press {
            Press::Quorum(consumer) => crew.launch(consumer.clone().consume()),
            Press::Single(consumer) => crew.launch(consumer.clone().consume()),
        };
        let consumption = Consumption { ended, _crew: crew };
        let former = self.consumption.borrow_mut().replace(consumption);
        drop(former);
    }

    fn adopt(&self, reading: Reading) {
        let latest = self.latest();
        let Reading {
            contents,
            committed,
            live,
            readers,
            origin,
        } = &reading;
        self.host().report(
            Event::info(c"ConfigBroadcasterApplyingSnapshotAndChanges")
                .detail(c"CurrentMostRecentVersion", latest.0)
                .detail(c"SnapshotSize", contents.snapshot.0.len())
                .detail(c"SnapshotVersion", contents.version.0)
                .detail(c"ChangesSize", contents.changes.mutations.len())
                .detail(c"ChangesVersion", committed.0)
                .detail(c"AnnotationsSize", contents.changes.annotations.len())
                .detail(c"ActiveReplicas", readers.len())
                .detail(c"LargestLiveVersion", live.0)
                .detail(
                    c"FromPreviousCoordinators",
                    i64::from(*origin == Origin::PreviousCoordinators),
                ),
        );
        let is_news = self.ledger.borrow().is_outdated_by(&reading);
        if is_news {
            let snapshot = contents.snapshot.clone();
            self.ledger
                .borrow_mut()
                .replace(snapshot, contents.version, *live);
            let changes = &contents.changes;
            self.publish(&changes.mutations, &changes.annotations, *committed);
            self.publish_snapshot(contents.version);
        }
        match origin {
            Origin::CurrentCoordinators => self.recognise(reading.readers),
            Origin::PreviousCoordinators => {}
        }
    }

    fn extend(&self, news: &News<'_>, readers: Vec<Bytes>) {
        self.host().report(
            Event::info(c"ConfigBroadcasterApplyingChanges")
                .detail(c"ChangesSize", news.mutations.len())
                .detail(c"AnnotationsSize", news.annotations.len())
                .detail(c"CurrentMostRecentVersion", self.latest().0)
                .detail(c"NewMostRecentVersion", news.committed.0)
                .detail(c"ActiveReplicas", readers.len()),
        );
        self.publish(news.mutations, news.annotations, news.committed);
        self.recognise(readers);
    }

    fn recognise(&self, readers: Vec<Bytes>) {
        self.registrar.borrow_mut().recognise(readers);
        self.turn_gate();
    }

    fn turn_gate(&self) {
        let gate = self.registrar.borrow().gate();
        let is_settled = self.admission.borrow().promised().outcome().is_some();
        match (gate, is_settled) {
            (Gate::Open, false) => {
                let admission = self.admission.borrow().clone();
                admission.settle(Ok(()));
            }
            (Gate::Shut, true) => {
                self.admission.take();
            }
            (Gate::Open, true) | (Gate::Shut, false) => {}
        }
    }

    fn publish(
        &self,
        mutations: &[Versioned<Mutation>],
        annotations: &[Versioned<Annotation>],
        latest: Version,
    ) {
        self.ledger
            .borrow_mut()
            .extend(mutations, annotations, latest);
        self.current_subscribers().iter().for_each(|subscriber| {
            let push = self.push_changes(subscriber, mutations, latest);
            self.dispatch(push);
        });
    }

    fn publish_snapshot(&self, version: Version) {
        let pushes: Vec<Operation<()>> = self
            .current_subscribers()
            .iter()
            .map(|subscriber| self.push_snapshot(subscriber, version))
            .collect();
        self.dispatch(async move { try_join_all(pushes).await.map(|_| ()) });
    }

    fn dispatch(&self, push: impl Future<Output = Result<(), Fault>> + 'static) {
        let trouble = self.trouble.clone();
        self.pushes
            .rely_on(asserting(push).inspect_err(move |fault| trouble.settle(Err(*fault))));
    }

    fn push_changes(
        &self,
        subscriber: &Subscriber<N::Client>,
        mutations: &[Versioned<Mutation>],
        latest: Version,
    ) -> Operation<()> {
        let seen = subscriber.seen.get();
        let news: Vec<Versioned<Mutation>> = mutations
            .iter()
            .filter(|mutation| seen < latest && mutation.version > seen)
            .filter(|mutation| subscriber.details.covers(&mutation.content.key))
            .cloned()
            .collect();
        news.iter()
            .map(|mutation| announcement(mutation, seen, subscriber.details.identity))
            .for_each(|event| self.host().report(event));
        match news.is_empty() {
            true => settled(),
            false => {
                subscriber.seen.set(latest);
                self.newsroom.count(Push::Changes);
                subscriber.client.extend(&news, latest)
            }
        }
    }

    fn push_snapshot(&self, subscriber: &Subscriber<N::Client>, version: Version) -> Operation<()> {
        match subscriber.seen.get() >= version {
            true => settled(),
            false => {
                self.newsroom.count(Push::Snapshot);
                let snapshot = self.snapshot_for(&subscriber.details);
                self.host().report(
                    Event::new(Severity::Debug, c"ConfigBroadcasterSnapshotRequest")
                        .detail(c"Size", snapshot.0.len())
                        .detail(c"Version", version.0),
                );
                subscriber.client.replace(&snapshot, version)
            }
        }
    }

    fn snapshot_for(&self, details: &Subscription) -> Snapshot {
        let ledger = self.ledger.borrow();
        let knobs = ledger.snapshot().0.iter();
        Snapshot(
            knobs
                .filter(|(key, _)| details.covers(key))
                .map(|(key, knob)| (key.clone(), knob.clone()))
                .collect(),
        )
    }

    fn current_subscribers(&self) -> Vec<Rc<Subscriber<N::Client>>> {
        self.subscribers.borrow().values().cloned().collect()
    }

    fn latest(&self) -> Version {
        self.ledger.borrow().latest()
    }

    fn host(&self) -> &N::Host {
        self.newsroom.host()
    }

    fn close(&self) {
        drop(self.handover.take());
        drop(self.watches.take());
        drop(self.subscribers.take());
        drop(self.registrations.take());
        self.pushes.dismiss();
        drop(self.consumption.take());
    }
}

fn blank(coordinators: u64) -> Readiness {
    Readiness {
        coordinators,
        snapshot: Snapshot::default(),
        version: NOTHING,
        live: NOTHING,
    }
}

fn registered_flag(registration: Registration) -> i64 {
    i64::from(registration.enrolment == Enrolment::Registered)
}

fn settled() -> Operation<()> {
    Box::pin(std::future::ready(Ok(())))
}

fn announcement(mutation: &Versioned<Mutation>, seen: Version, client: Identity) -> Event {
    let Mutation { key, change, .. } = &mutation.content;
    let event = Event::new(Severity::Debug, c"ConfigBroadcasterSendingChangeMutation")
        .detail(c"Version", mutation.version.0)
        .detail(c"ReqLastSeenVersion", seen.0)
        .detail(c"ConfigClass", key.class_label())
        .detail(c"KnobName", &key.knob)
        .detail(c"ClientID", client.label());
    match change {
        Change::Set(knob) => event
            .detail(c"Op", "Set".to_owned())
            .detail(c"KnobValue", &knob.text),
        Change::Clear => event.detail(c"Op", "Clear".to_owned()),
    }
}
