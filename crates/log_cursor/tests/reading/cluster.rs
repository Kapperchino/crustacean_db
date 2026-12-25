use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ffi::CStr,
    fmt::{Display, Formatter},
    ops::{Range, RangeInclusive},
    rc::Rc,
    sync::Mutex,
    thread,
};

use crustacean_core::{tag::Tag, version::Version};
use crustacean_log_cursor::{
    faults::{BROKEN_PROMISE, CONNECTION_FAILED, END_OF_STREAM, OPERATION_OBSOLETE},
    message::Page,
    network::{
        Address, Door, Emptiness, Health, Identity, LogNetwork, LogServer, Request, Signal, Stream,
        Turn,
    },
    position::LogVersion,
    reader::{Known, Reply, Spill},
};
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
    promise::{Promise, Promised},
    tasks::TaskId,
};
use futures::{FutureExt, future::LocalBoxFuture};

const WORKERS: usize = 4;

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

#[derive(Clone)]
pub struct Dice(Rc<Cell<u64>>);

impl Dice {
    pub fn seeded(seed: u64) -> Self {
        Self(Rc::new(Cell::new(
            seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1,
        )))
    }

    pub fn roll(&self) -> u64 {
        let mut state = self.0.get();
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        self.0.set(state);
        state.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    pub fn below(&self, limit: u64) -> u64 {
        (self.roll() >> 16) % limit
    }

    pub fn within(&self, range: Range<usize>) -> usize {
        range.start + self.below((range.end - range.start) as u64) as usize
    }

    pub fn one_in(&self, odds: u64) -> bool {
        self.below(odds) == 0
    }

    pub fn fraction(&self) -> f64 {
        self.below(1 << 20) as f64 / f64::from(1 << 20)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub version: LogVersion,
    pub tags: Vec<Tag>,
    pub body: Vec<u8>,
}

impl Record {
    pub fn encoded(&self) -> Vec<u8> {
        let length = 4 + 2 + self.tags.len() * Tag::ENCODED_SIZE + self.body.len();
        let length = (length as u32).to_le_bytes();
        let count = (self.tags.len() as u16).to_le_bytes();
        let tags = self.tags.iter().flat_map(|tag| tag.encoded()).collect();
        [
            length.to_vec(),
            self.version.sub.to_le_bytes().to_vec(),
            count.to_vec(),
            tags,
            self.body.clone(),
        ]
        .concat()
    }
}

#[derive(Clone)]
pub struct Paper(Rc<[u8]>);

impl Paper {
    pub fn printed(records: &[Record]) -> Self {
        let contents: Vec<u8> = records
            .chunk_by(|left, right| left.version.version == right.version.version)
            .flat_map(|chunk| {
                let version = chunk[0].version.version.0.to_le_bytes();
                let header = [(-1_i32).to_le_bytes().to_vec(), version.to_vec()].concat();
                header
                    .into_iter()
                    .chain(chunk.iter().flat_map(Record::encoded))
            })
            .collect();
        Self::compose(&contents)
    }
}

impl Page for Paper {
    fn compose(contents: &[u8]) -> Self {
        Self(Rc::from(contents))
    }

    fn bytes(&self) -> &[u8] {
        &self.0
    }
}

type Finish = Box<dyn FnOnce()>;

struct Timer {
    due: f64,
    finish: Finish,
}

struct State {
    now: f64,
    timers: Vec<Timer>,
    identities: u64,
    notices: Vec<Event>,
    asked: usize,
    released: Vec<usize>,
}

struct Ticket {
    cluster: Cluster,
    number: usize,
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.cluster.state.borrow_mut().released.push(self.number);
    }
}

#[derive(Clone)]
pub struct Cluster {
    pub dice: Dice,
    state: Rc<RefCell<State>>,
}

impl Cluster {
    pub fn seeded(seed: u64) -> Self {
        Self {
            dice: Dice::seeded(seed),
            state: Rc::new(RefCell::new(State {
                now: 0.0,
                timers: Vec::new(),
                identities: 0,
                notices: Vec::new(),
                asked: 0,
                released: Vec::new(),
            })),
        }
    }

    pub fn notices(&self, kind: &CStr) -> Vec<Event> {
        let state = self.state.borrow();
        let notices = state.notices.iter();
        notices
            .filter(|event| event.kind == kind)
            .cloned()
            .collect()
    }

    pub fn released(&self) -> Vec<usize> {
        self.state.borrow().released.clone()
    }

    fn issue(&self) -> Ticket {
        let mut state = self.state.borrow_mut();
        let number = state.asked;
        state.asked += 1;
        Ticket {
            cluster: self.clone(),
            number,
        }
    }

    pub fn after(&self, seconds: f64, finish: impl FnOnce() + 'static) {
        let mut state = self.state.borrow_mut();
        let due = state.now + seconds;
        state.timers.push(Timer {
            due,
            finish: Box::new(finish),
        });
    }

    pub fn run<T: 'static>(&self, work: impl Future<Output = T> + 'static) -> T {
        let result = Rc::new(RefCell::new(None));
        let slot = result.clone();
        TaskId::detach(Box::pin(async move {
            let value = work.await;
            *slot.borrow_mut() = Some(value);
        }));
        while result.borrow().is_none() {
            self.step();
        }
        result.take().expect("the work finished")
    }

    fn step(&self) {
        let timer = {
            let mut state = self.state.borrow_mut();
            let next = (0..state.timers.len())
                .min_by(|left, right| state.timers[*left].due.total_cmp(&state.timers[*right].due))
                .expect("the work is stuck");
            let timer = state.timers.remove(next);
            state.now = timer.due;
            timer
        };
        (timer.finish)();
    }

    fn wait(&self, seconds: f64) -> Operation<()> {
        let promise = Promise::default();
        let promised = promise.promised();
        self.after(seconds, move || promise.settle(Ok(())));
        promised.boxed_local()
    }
}

impl Host for Cluster {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }

    fn spawn(&self, task: LocalBoxFuture<'static, ()>) {
        TaskId::detach(task);
    }

    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }

    fn set_priority(&self, _priority: Priority) {}

    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        self.wait(seconds)
    }

    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }

    fn hand_over(&self, priority: Priority) -> Operation<()> {
        self.pause(0.0, priority)
    }

    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        self.breathe()
    }

    fn breathe(&self) -> Option<Operation<()>> {
        self.dice.one_in(4).then(|| self.wait(0.0))
    }

    fn now(&self) -> f64 {
        self.state.borrow().now
    }

    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        self.dice.one_in(4)
    }

    fn uniform(&self) -> f64 {
        self.dice.fraction()
    }

    fn between(&self, range: Range<i64>) -> i64 {
        range.start + self.dice.below((range.end - range.start) as u64) as i64
    }

    fn skewed(&self, range: Range<i64>) -> i64 {
        self.between(range)
    }

    fn report(&self, event: Event) {
        self.state.borrow_mut().notices.push(event);
    }
}

impl LogNetwork for Cluster {
    type Page = Paper;
    type Server = Replica;

    fn random_identity(&self) -> Identity {
        let mut state = self.state.borrow_mut();
        state.identities += 1;
        Identity([state.identities, 0])
    }

    fn partitions_end(&self) -> f64 {
        f64::INFINITY
    }
}

struct Machine {
    identity: Cell<Option<Identity>>,
    health: Cell<Health>,
    records: Vec<Record>,
    reached: Cell<Version>,
    popped: Cell<Version>,
    changed: RefCell<Promise<()>>,
    stirred: RefCell<Promise<()>>,
    sequences: RefCell<BTreeMap<[u64; 2], Vec<Promise<Version>>>>,
}

#[derive(Clone, Copy)]
enum Link {
    Redelivered,
    Streamed,
}

#[derive(Clone, Copy)]
struct Session {
    identity: Option<Identity>,
    link: Link,
}

#[derive(Clone)]
pub struct Replica {
    cluster: Cluster,
    machine: Rc<Machine>,
}

impl Replica {
    pub fn new(cluster: &Cluster, records: Vec<Record>) -> Self {
        Self {
            cluster: cluster.clone(),
            machine: Rc::new(Machine {
                identity: Cell::new(Some(cluster.random_identity())),
                health: Cell::new(Health::Available),
                records,
                reached: Cell::new(Version(0)),
                popped: Cell::new(Version(0)),
                changed: RefCell::default(),
                stirred: RefCell::default(),
                sequences: RefCell::default(),
            }),
        }
    }

    pub fn reach(&self, version: Version) {
        self.machine
            .reached
            .set(self.machine.reached.get().max(version));
        self.stir();
    }

    pub fn pop(&self, version: Version) {
        self.machine.popped.set(version);
    }

    pub fn fail(&self) {
        self.machine.health.set(Health::Failed);
        self.stir();
    }

    pub fn recover(&self) {
        self.machine.health.set(Health::Available);
        self.stir();
    }

    pub fn vanish(&self) {
        self.assume(None);
    }

    pub fn restart(&self) {
        self.assume(Some(self.cluster.random_identity()));
    }

    pub fn announce(&self) {
        let changed = self.machine.changed.take();
        changed.settle(Ok(()));
    }

    fn assume(&self, identity: Option<Identity>) {
        self.machine.identity.set(identity);
        self.machine.sequences.take();
        let changed = self.machine.changed.take();
        self.stir();
        changed.settle(Ok(()));
    }

    fn stir(&self) {
        let stirred = self.machine.stirred.take();
        stirred.settle(Ok(()));
    }

    fn stirred(&self) -> Promised<()> {
        self.machine.stirred.borrow().promised()
    }

    async fn answer(self, session: Session, request: Request) -> Outcome {
        self.cluster
            .wait(self.cluster.dice.fraction() / 8.0)
            .await?;
        let begin = self.begin_of(session, &request).await?;
        let blocked = begin >= self.machine.reached.get();
        match (blocked, request.emptiness) {
            (true, Emptiness::Reported) => Err(Fault::genuine(END_OF_STREAM)),
            _ => {
                self.await_data_from(begin, session).await?;
                let reply = self.reply_from(begin, request.tag);
                self.continue_sequence(request.turn, reply.end)?;
                self.cluster
                    .wait(self.cluster.dice.fraction() / 8.0)
                    .await?;
                Ok(reply)
            }
        }
    }

    async fn begin_of(&self, session: Session, request: &Request) -> Result<Version, Fault> {
        self.connect(session).await?;
        match request.turn {
            None => Ok(request.begin),
            Some(turn) => {
                let position = self.turn(turn, request.begin);
                position.await
            }
        }
    }

    fn turn(&self, turn: Turn, begin: Version) -> Promised<Version> {
        let mut sequences = self.machine.sequences.borrow_mut();
        let sequence = sequences.entry(turn.cursor.0).or_insert_with(|| {
            let first = Promise::default();
            first.settle(Ok(begin));
            vec![first]
        });
        let index = turn.sequence as usize;
        sequence.resize_with(sequence.len().max(index + 1), Promise::default);
        sequence[index].promised()
    }

    fn continue_sequence(&self, turn: Option<Turn>, end: Version) -> Result<(), Fault> {
        match turn {
            Some(_) if self.cluster.dice.one_in(12) => {
                self.machine.sequences.take();
                Err(Fault::genuine(OPERATION_OBSOLETE))
            }
            Some(turn) => {
                let next = Turn {
                    sequence: turn.sequence + 1,
                    ..turn
                };
                self.turn(next, end);
                let sequences = self.machine.sequences.borrow();
                let promise = sequences[&turn.cursor.0][next.sequence as usize].clone();
                drop(sequences);
                promise.settle(Ok(end));
                Ok(())
            }
            None => Ok(()),
        }
    }

    async fn await_data_from(&self, begin: Version, session: Session) -> Result<(), Fault> {
        while self.is_unreachable(session)? || begin >= self.machine.reached.get() {
            self.stirred().await?;
        }
        Ok(())
    }

    async fn connect(&self, session: Session) -> Result<(), Fault> {
        while self.is_unreachable(session)? {
            self.stirred().await?;
        }
        Ok(())
    }

    fn is_unreachable(&self, session: Session) -> Result<bool, Fault> {
        let is_same = self.machine.identity.get() == session.identity;
        match (is_same, self.machine.health.get(), session.link) {
            (false, _, Link::Redelivered) => Err(Fault::genuine(BROKEN_PROMISE)),
            (false, _, Link::Streamed) => Err(Fault::genuine(CONNECTION_FAILED)),
            (true, Health::Available, _) => Ok(false),
            (true, Health::Failed, Link::Redelivered) => Ok(true),
            (true, Health::Failed, Link::Streamed) => Err(Fault::genuine(CONNECTION_FAILED)),
        }
    }

    fn reply_from(&self, begin: Version, tag: Tag) -> Reply<Paper> {
        let (dice, machine) = (&self.cluster.dice, &self.machine);
        let extent = 1 + dice.below(12) as i64;
        let end = Version(begin.0 + extent).min(machine.reached.get());
        let popped = machine.popped.get();
        let records: Vec<Record> = machine
            .records
            .iter()
            .filter(|record| record.tags.contains(&tag))
            .filter(|record| (begin.max(popped)..end).contains(&record.version.version))
            .cloned()
            .collect();
        Reply {
            page: Paper::printed(&records),
            begin: Some(begin),
            end,
            popped: (popped > begin).then_some(popped),
            known: Known {
                latest: machine.reached.get(),
                committed: end,
            },
            spill: match dice.below(3) {
                0 => Spill::Only,
                _ => Spill::Partial,
            },
        }
    }
}

type Outcome = Result<Reply<Paper>, Fault>;

pub struct Change(Promised<()>);

impl Signal for Change {
    fn wait(&self) -> Operation<()> {
        self.0.clone().boxed_local()
    }
}

pub struct Home(Identity);

impl Display for Home {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

impl Address for Home {
    fn reset_connection(&self) {}
}

pub struct Channel {
    replica: Replica,
    identity: Option<Identity>,
    request: Request,
    begin: Rc<Cell<Version>>,
}

impl Stream<Paper> for Channel {
    fn next(&self) -> Operation<Reply<Paper>> {
        let (replica, begin) = (self.replica.clone(), self.begin.clone());
        let request = Request {
            begin: begin.get(),
            ..self.request
        };
        let session = Session {
            identity: self.identity,
            link: Link::Streamed,
        };
        async move {
            let reply = replica.answer(session, request).await?;
            begin.set(reply.end);
            Ok(reply)
        }
        .boxed_local()
    }
}

impl LogServer for Replica {
    type Page = Paper;
    type Signal = Change;
    type Stream = Channel;
    type Address = Home;

    fn identity(&self) -> Option<Identity> {
        self.machine.identity.get()
    }

    fn next_change(&self) -> Change {
        Change(self.machine.changed.borrow().promised())
    }

    fn address(&self, _door: Door) -> Result<Home, Fault> {
        self.identity().map(Home).ok_or(Fault::INTERNAL)
    }

    fn request(&self, request: Request, _priority: Priority) -> Operation<Reply<Paper>> {
        let session = Session {
            identity: self.identity(),
            link: Link::Redelivered,
        };
        let (ticket, answer) = (self.cluster.issue(), self.clone().answer(session, request));
        async move {
            let _ticket = ticket;
            answer.await
        }
        .boxed_local()
    }

    fn open_stream(&self, request: Request) -> Result<Channel, Fault> {
        let identity = self.identity().ok_or(Fault::INTERNAL)?;
        Ok(Channel {
            replica: self.clone(),
            identity: Some(identity),
            request,
            begin: Rc::new(Cell::new(request.begin)),
        })
    }

    fn health(&self, _door: Door) -> Health {
        self.machine.health.get()
    }

    fn becomes(&self, _door: Door, health: Health) -> Operation<()> {
        let replica = self.clone();
        async move {
            while replica.machine.health.get() != health {
                replica.stirred().await?;
            }
            Ok(())
        }
        .boxed_local()
    }
}
