#![allow(dead_code)]

use std::{
    cell::{Cell, RefCell, RefMut},
    collections::BTreeMap,
    ffi::CStr,
    ops::{Range, RangeInclusive},
    rc::Rc,
    sync::Mutex,
    thread,
};

use bytes::Bytes;
use crustacean_coordination::{
    ask::{Ask, Reply},
    chamber::{Admission, Call, Chamber, ChamberSettings},
    coordinators::Coordinators,
    election::{Candidacy, ElectionRequest, Forward, Pulse},
    generation::Generation,
    identity::Identity,
    leader::Leader,
    nomination::Tempo,
    office::{Audience, Bulletin, Departure, Office, Visitor},
    register::{Register, Snapshot},
    registry::{ReadRegister, RegisterRequest, Registry, WriteRegister},
    seat::SeatSettings,
    store::{Presence, Row, Store},
};
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    crew::Crew,
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::{Promise, Promised},
    question::Question,
    tasks::TaskId,
};
use futures::{
    FutureExt,
    channel::mpsc::{UnboundedSender, unbounded},
    future::{LocalBoxFuture, pending},
};

pub const BROKEN: Fault = Fault::genuine(ErrorCode::BROKEN_PROMISE);
pub const UNWRITABLE: Fault = Fault::genuine(ErrorCode::IO_ERROR);
pub const POLLING: f64 = 2.0;
pub const HEARTBEAT: f64 = 0.5;
pub const SLOWEST_LETTER: f64 = 0.25;
const SLOWEST_COMMIT: f64 = 0.2;
const NANOSECONDS: f64 = 1e9;
const WORKERS: usize = 4;
const CHAMBER: ChamberSettings = ChamberSettings {
    seat: SeatSettings {
        tempo: Tempo {
            shortest_wait: 0.05,
            longest_wait: 1.0,
            growth: 1.2,
            polling: POLLING,
        },
        crowd_limit: 1000,
        usual_crowd: 100.0,
        clearing_time: 1000.0,
        contact_patience: 20.0,
        visit_interval: 600.0,
    },
    admission: Admission::OwnCluster,
    forward_patience: 345_600.0,
};

pub fn for_each_seed(seeds: RangeInclusive<u64>, check: impl Fn(u64) + Sync) {
    let remaining = Mutex::new(seeds);
    let claim = || remaining.lock().expect("claims never panic").next();
    let work = || std::iter::from_fn(claim).for_each(&check);
    thread::scope(|scope| {
        (0..WORKERS).for_each(|_| {
            scope.spawn(work);
        });
    });
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mood {
    Calm,
    Mischievous,
}

type Deed = Box<dyn FnOnce()>;

struct Clockwork {
    now: Cell<u64>,
    booked: Cell<u64>,
    dice: Cell<u64>,
    mood: Mood,
    agenda: RefCell<BTreeMap<(u64, u64), Deed>>,
    clusters: RefCell<BTreeMap<Bytes, Rc<[Desk]>>>,
    questions: Rc<()>,
    unanswered: RefCell<Vec<(Site, usize)>>,
    foreseen: Cell<Option<&'static CStr>>,
    troubles: RefCell<Vec<Event>>,
}

#[derive(Clone)]
pub struct Town(Rc<Clockwork>);

impl Town {
    pub fn founded(seed: u64, mood: Mood) -> Self {
        Self(Rc::new(Clockwork {
            now: Cell::new(0),
            booked: Cell::new(0),
            dice: Cell::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1),
            mood,
            agenda: RefCell::default(),
            clusters: RefCell::default(),
            questions: Rc::default(),
            unanswered: RefCell::default(),
            foreseen: Cell::default(),
            troubles: RefCell::default(),
        }))
    }

    pub fn foresee(&self, kind: &'static CStr) {
        self.0.foreseen.set(Some(kind));
    }

    pub fn take_troubles(&self) -> Vec<Event> {
        self.0.troubles.take()
    }

    pub fn unanswered_at(&self, component: &str, number: u32) -> Vec<usize> {
        let unanswered = self.0.unanswered.borrow();
        unanswered
            .iter()
            .filter(|(site, _)| site.component == component && site.number == number)
            .map(|(_, questions)| *questions)
            .collect()
    }

    pub fn roll(&self) -> u64 {
        let mut state = self.0.dice.get();
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        self.0.dice.set(state);
        state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 16
    }

    pub fn below(&self, limit: u64) -> u64 {
        self.roll() % limit
    }

    pub fn one_in(&self, odds: u64) -> bool {
        self.below(odds) == 0
    }

    pub fn fresh_identity(&self) -> Identity {
        Identity {
            first: self.roll(),
            second: self.roll() | 1,
        }
    }

    pub fn later(&self, seconds: f64, deed: impl FnOnce() + 'static) {
        let due = self.0.now.get() + (seconds * NANOSECONDS) as u64;
        let order = self.0.booked.get();
        self.0.booked.set(order + 1);
        self.0
            .agenda
            .borrow_mut()
            .insert((due, order), Box::new(deed));
    }

    pub fn wait(&self, seconds: f64) -> Operation<()> {
        self.pause(seconds, Priority::DEFAULT_DELAY)
    }

    pub fn wait_up_to(&self, seconds: f64) -> Operation<()> {
        self.wait(seconds * self.uniform())
    }

    pub fn live_until(&self, end: f64) {
        let end = (end * NANOSECONDS) as u64;
        while let Some(((due, _), deed)) = self.next_deed(end) {
            self.0.now.set(due);
            deed();
        }
        self.0.now.set(end);
    }

    fn next_deed(&self, end: u64) -> Option<((u64, u64), Deed)> {
        let mut agenda = self.0.agenda.borrow_mut();
        let entry = agenda.first_entry()?;
        (entry.key().0 <= end).then(|| entry.remove_entry())
    }

    pub fn found_cluster(&self, connection: &'static str, desks: usize) -> Cluster {
        let connection = Bytes::from_static(connection.as_bytes());
        let key = connection
            .split(|byte| *byte == b'@')
            .next()
            .map(Bytes::copy_from_slice)
            .unwrap_or_default();
        let desks: Rc<[Desk]> = (0..desks)
            .map(|_| Desk::opened(self.clone(), connection.clone()))
            .collect();
        self.0
            .clusters
            .borrow_mut()
            .insert(connection.clone(), desks.clone());
        Cluster {
            town: self.clone(),
            connection,
            key,
            desks,
        }
    }

    pub fn disturb(&self, cluster: &Cluster, until: f64) {
        let (town, cluster) = (self.clone(), cluster.clone());
        TaskId::detach(Box::pin(async move {
            while town.now() < until {
                town.wait_up_to(6.0).await.expect("time passes");
                let desk = &cluster.desks[town.below(cluster.desks.len() as u64) as usize];
                desk.crash();
                town.wait_up_to(3.0).await.expect("time passes");
                desk.open();
            }
        }));
    }
}

impl Host for Town {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::detach(task);
    }

    fn now(&self) -> f64 {
        self.0.now.get() as f64 / NANOSECONDS
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        let promise = Promise::default();
        let promised = promise.promised();
        self.later(seconds, move || promise.settle(Ok(())));
        promised.boxed_local()
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds * (0.9 + 0.2 * self.uniform()), priority)
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }

    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }

    fn breathe(&self) -> Option<Operation<()>> {
        None
    }

    fn misbehaves(&self, site: Site, _odds: Odds) -> bool {
        let questions = Rc::strong_count(&self.0.questions) - 1;
        self.0.unanswered.borrow_mut().push((site, questions));
        self.0.mood == Mood::Mischievous && self.one_in(4)
    }

    fn uniform(&self) -> f64 {
        self.below(1 << 32) as f64 / (1_u64 << 32) as f64
    }

    fn between(&self, range: Range<i64>) -> i64 {
        range.start + self.below((range.end - range.start) as u64) as i64
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        self.between(range)
    }

    fn report(&self, event: Event) {
        let is_foreseen = self.0.foreseen.get() == Some(event.kind);
        assert!(
            is_foreseen || event.severity != Severity::Error,
            "{:?}",
            event.kind
        );
        let is_ordinary = matches!(
            event.severity,
            Severity::Verbose | Severity::Debug | Severity::Info
        );
        if is_foreseen || !is_ordinary {
            self.0.troubles.borrow_mut().push(event);
        }
    }
}

#[derive(Default)]
struct Shelves {
    durable: BTreeMap<Bytes, Bytes>,
    current: BTreeMap<Bytes, Bytes>,
}

#[derive(Clone)]
pub struct Cabinet {
    town: Town,
    shelves: Rc<RefCell<Shelves>>,
    openings: Rc<Cell<u64>>,
    condition: Rc<Cell<Condition>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Condition {
    #[default]
    Standing,
    Sealed,
    Demolished,
}

impl Cabinet {
    pub fn new(town: Town) -> Self {
        Self {
            town,
            shelves: Rc::default(),
            openings: Rc::default(),
            condition: Rc::default(),
        }
    }

    pub fn durable(&self) -> BTreeMap<Bytes, Bytes> {
        self.shelves.borrow().durable.clone()
    }

    pub fn crash(&self) {
        self.openings.set(self.openings.get() + 1);
        let mut shelves = self.shelves.borrow_mut();
        shelves.current = shelves.durable.clone();
    }

    pub fn demolish(&self) {
        self.condition.set(Condition::Demolished);
    }

    pub fn seal(&self) {
        self.condition.set(Condition::Sealed);
    }

    fn enter(&self) {
        let condition = self.condition.get();
        assert_ne!(
            condition,
            Condition::Demolished,
            "a store is used after its end"
        );
    }

    fn alter(&self) -> Result<RefMut<'_, Shelves>, Fault> {
        self.enter();
        match self.condition.get() {
            Condition::Sealed => Err(UNWRITABLE),
            Condition::Standing | Condition::Demolished => Ok(self.shelves.borrow_mut()),
        }
    }

    pub fn burn(&self) {
        self.openings.set(self.openings.get() + 1);
        *self.shelves.borrow_mut() = Shelves::default();
    }
}

impl Store for Cabinet {
    fn presence(&self) -> Presence {
        match self.shelves.borrow().durable.is_empty() {
            true => Presence::Absent,
            false => Presence::Present,
        }
    }

    fn read(&self, key: &Bytes) -> Operation<Option<Bytes>> {
        self.enter();
        let value = self.shelves.borrow().current.get(key).cloned();
        let delay = self.town.wait_up_to(0.01);
        Box::pin(async move { delay.await.map(|()| value) })
    }

    fn scan(&self, range: Range<Bytes>) -> Operation<Vec<Row>> {
        self.enter();
        let rows = self
            .shelves
            .borrow()
            .current
            .range(range)
            .map(|(key, value)| Row {
                key: key.clone(),
                value: value.clone(),
            })
            .collect();
        let delay = self.town.wait_up_to(0.01);
        Box::pin(async move { delay.await.map(|()| rows) })
    }

    fn set(&self, key: &Bytes, value: &Bytes) -> Result<(), Fault> {
        self.alter()?.current.insert(key.clone(), value.clone());
        Ok(())
    }

    fn clear(&self, key: &Bytes) -> Result<(), Fault> {
        self.alter()?.current.remove(key);
        Ok(())
    }

    fn clear_range(&self, range: Range<Bytes>) -> Result<(), Fault> {
        assert!(range.start <= range.end, "a range is inverted");
        self.alter()?.current.retain(|key, _| !range.contains(key));
        Ok(())
    }

    fn failure(&self) -> Operation<()> {
        self.enter();
        pending().boxed_local()
    }

    fn commit(&self) -> Operation<()> {
        self.enter();
        let promise = Promise::default();
        let promised = promise.promised();
        let contents = self.shelves.borrow().current.clone();
        let (cabinet, opening) = (self.clone(), self.openings.get());
        self.town
            .later(SLOWEST_COMMIT * self.town.uniform(), move || {
                if cabinet.openings.get() == opening {
                    cabinet.shelves.borrow_mut().durable = contents;
                    promise.settle(Ok(()));
                }
            });
        promised.boxed_local()
    }
}

#[derive(Clone)]
pub struct Bureau {
    town: Town,
    connection: Bytes,
}

pub struct Gallery;

pub struct Guest;

impl Visitor for Guest {
    fn redirect(self, _bulletin: Identity, _connection: &Bytes) {}
    fn refuse(self, _fault: Fault) {}
}

impl Audience for Gallery {
    type Visitor = Guest;
    type Contacts = ();
    type Pursuit = ();

    fn pursue(&self, _contacts: &()) {}
    fn admit(&self, _visitor: &Guest) {}
    fn dismiss(&self, _visitor: &Guest) {}
    fn inform(&self, _visitor: Guest) {}
    fn bulletin(&self) -> Bulletin {
        Bulletin::Unwritten
    }
    fn next_bulletin(&self) -> Operation<()> {
        Promised::never().boxed_local()
    }
    fn redirect(&self, _bulletin: Identity, _connection: &Bytes) {}
    fn leader(&self) -> Option<Leader> {
        None
    }
    fn next_leader(&self) -> Operation<()> {
        Promised::never().boxed_local()
    }
}

impl Office for Bureau {
    type Host = Town;
    type Audience = Gallery;

    fn host(&self) -> &Town {
        &self.town
    }
    fn fresh_identity(&self) -> Identity {
        self.town.fresh_identity()
    }
    fn audience(&self) -> Gallery {
        Gallery
    }
    fn connection(&self) -> Bytes {
        self.connection.clone()
    }
    fn cluster_name(&self) -> Bytes {
        let name = self.connection.split(|byte| *byte == b':').next();
        name.map(Bytes::copy_from_slice).unwrap_or_default()
    }
    fn cluster_key(&self) -> Bytes {
        let key = self.connection.split(|byte| *byte == b'@').next();
        key.map(Bytes::copy_from_slice).unwrap_or_default()
    }
    fn coordinators_in(&self, _contacts: &()) -> Bytes {
        Bytes::from_static(b"1.0.0.9:1")
    }
    fn normalized(&self, connection: &Bytes) -> Result<Bytes, Fault> {
        Ok(connection.clone())
    }
    fn take_role(&self) {}
    fn keep_role(&self) -> Operation<()> {
        Promised::never().boxed_local()
    }
    fn leave_role(&self, departure: Departure) {
        assert!(!matches!(departure, Departure::Failed(_)), "{departure:?}");
    }
}

pub enum Letter {
    Register(RegisterRequest),
    Election(ElectionRequest<Bureau>),
}

struct Trays {
    registers: UnboundedSender<Result<RegisterRequest, Fault>>,
    elections: UnboundedSender<Result<Call<Bureau>, Fault>>,
    _crew: Crew,
}

#[derive(Clone)]
pub struct Desk {
    pub cabinet: Cabinet,
    bureau: Bureau,
    trays: Rc<RefCell<Option<Trays>>>,
}

impl Desk {
    fn opened(town: Town, connection: Bytes) -> Self {
        let desk = Self {
            cabinet: Cabinet::new(town.clone()),
            bureau: Bureau { town, connection },
            trays: Rc::default(),
        };
        desk.open();
        desk
    }

    pub fn open(&self) {
        let store = Rc::new(self.cabinet.clone());
        let (registers, readings) = unbounded();
        let (elections, calls) = unbounded();
        let crew = Crew::default();
        let registry = Registry::new(self.bureau.town.clone(), store.clone());
        let chamber = Chamber::new(self.bureau.clone(), store, CHAMBER);
        crew.add(async move {
            registry.serve(readings).await.expect("registers serve");
            Ok(())
        });
        crew.add(async move {
            chamber.serve(calls).await.expect("chambers serve");
            Ok(())
        });
        *self.trays.borrow_mut() = Some(Trays {
            registers,
            elections,
            _crew: crew,
        });
    }

    pub fn crash(&self) {
        let trays = self.trays.take();
        self.cabinet.crash();
        drop(trays);
    }

    pub fn receive(&self, letter: Letter) {
        if let Some(trays) = &*self.trays.borrow() {
            match letter {
                Letter::Register(request) => drop(trays.registers.unbounded_send(Ok(request))),
                Letter::Election(request) => {
                    drop(trays.elections.unbounded_send(Ok(Call::Election(request))));
                }
            }
        }
    }
}

pub struct Courier<A>(Promise<A>);

impl<A: 'static> Courier<A> {
    pub fn reply(promise: Promise<A>) -> Reply<A> {
        let courier = Self(promise);
        Reply::new(move |outcome| courier.0.settle(outcome))
    }
}

impl<A> Drop for Courier<A> {
    fn drop(&mut self) {
        self.0.settle(Err(BROKEN));
    }
}

#[derive(Clone)]
pub struct Cluster {
    pub town: Town,
    pub connection: Bytes,
    pub key: Bytes,
    pub desks: Rc<[Desk]>,
}

impl Cluster {
    pub fn register(&self, desk: usize) -> Register {
        let stored = self.desks[desk].cabinet.durable().remove(&self.key);
        Register::stored(stored, &self.town).expect("registers are stored whole")
    }

    fn ask<A: Clone + 'static>(
        &self,
        coordinator: usize,
        letter: impl Fn(Reply<A>) -> Letter + 'static,
    ) -> Operation<A> {
        let (town, desk) = (self.town.clone(), self.desks[coordinator].clone());
        let question = town.0.questions.clone();
        Box::pin(async move {
            let _question = question;
            let mut answer = Err(BROKEN);
            while matches!(answer, Err(BROKEN)) {
                town.wait_up_to(SLOWEST_LETTER).await?;
                let promise = Promise::default();
                let promised = promise.promised();
                desk.receive(letter(Courier::reply(promise)));
                answer = promised.await;
                town.wait_up_to(SLOWEST_LETTER).await?;
                if town.one_in(20) {
                    answer = Err(BROKEN);
                }
            }
            answer
        })
    }
}

impl Coordinators for Cluster {
    type Host = Town;

    fn host(&self) -> &Town {
        &self.town
    }

    fn fresh_identity(&self) -> Identity {
        self.town.fresh_identity()
    }

    fn count(&self) -> usize {
        self.desks.len()
    }

    fn read(&self, coordinator: usize, generation: Generation) -> Question<Register> {
        let key = self.key.clone();
        self.ask(coordinator, move |reply| {
            let question = ReadRegister {
                key: key.clone(),
                generation,
                sender: Bytes::new(),
            };
            Letter::Register(RegisterRequest::Read(Ask { question, reply }))
        })
        .map(|answer| answer.map(|Snapshot(register)| register))
        .boxed_local()
        .into()
    }

    fn write(
        &self,
        coordinator: usize,
        generation: Generation,
        value: &Bytes,
    ) -> Question<Generation> {
        let (key, value) = (self.key.clone(), value.clone());
        self.ask(coordinator, move |reply| {
            let question = WriteRegister {
                key: key.clone(),
                value: value.clone(),
                generation,
                sender: Bytes::new(),
            };
            Letter::Register(RegisterRequest::Write(Ask { question, reply }))
        })
        .into()
    }

    fn stand(
        &self,
        coordinator: usize,
        candidate: &Leader,
        known: Identity,
        previous: Identity,
    ) -> Operation<Option<Leader>> {
        let (key, candidate) = (self.key.clone(), candidate.clone());
        self.ask(coordinator, move |reply| {
            let question = Candidacy {
                key: key.clone(),
                candidate: candidate.clone(),
                known,
                previous,
            };
            Letter::Election(ElectionRequest::Candidacy(Ask { question, reply }))
        })
    }

    fn pulse(&self, coordinator: usize, leader: &Leader, previous: Identity) -> Operation<bool> {
        let (key, leader) = (self.key.clone(), leader.clone());
        self.ask(coordinator, move |reply| {
            let question = Pulse {
                key: key.clone(),
                leader: leader.clone(),
                previous,
            };
            Letter::Election(ElectionRequest::Pulse(Ask { question, reply }))
        })
    }

    fn forward(&self, coordinator: usize, connection: &Bytes) -> Operation<()> {
        let (key, connection) = (self.key.clone(), connection.clone());
        self.ask(coordinator, move |reply| {
            let question = Forward {
                key: key.clone(),
                connection: connection.clone(),
            };
            Letter::Election(ElectionRequest::Forward(Ask { question, reply }))
        })
    }

    fn address(&self, coordinator: usize) -> Bytes {
        coordinator.to_string().into()
    }

    fn lock_configuration(&self) -> Operation<()> {
        Promised::settled(Ok(())).boxed_local()
    }

    fn connection(&self) -> Bytes {
        self.connection.clone()
    }

    fn elsewhere(&self, connection: &Bytes) -> Result<Self, Fault> {
        let desks = self.town.0.clusters.borrow().get(connection).cloned();
        let key = connection.split(|byte| *byte == b'@').next();
        Ok(Self {
            town: self.town.clone(),
            connection: connection.clone(),
            key: key.map(Bytes::copy_from_slice).unwrap_or_default(),
            desks: desks.ok_or(Fault::MISSING)?,
        })
    }

    fn normalized(&self, connection: &Bytes) -> Result<Bytes, Fault> {
        Ok(connection.clone())
    }
}
