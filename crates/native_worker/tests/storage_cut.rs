#[allow(dead_code)]
#[path = "../../storage/tests/machine/mod.rs"]
mod machine;

use crustacean_log::storage::{Deadline, Storage};
use crustacean_runtime::{host::Operation, promise::Promise};
use crustacean_storage::table::{Row, Scan};
use futures::FutureExt;

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::{Rc, Weak},
    sync::atomic::{AtomicI64, Ordering::Relaxed},
};

use bytes::Bytes;
use crustacean_backup::change::{Change, Kind as Kinds};
use crustacean_core::{
    atomic::AtomicOp,
    error::ErrorCode,
    key::KeyRange,
    mutation::Mutation,
    protocol::Continuation,
    selector::{Anchor, KeySelector},
    store::Snapshot,
    version::Version,
};
use crustacean_log_cursor::{
    cursor::{Cursor, Shared},
    launched::Launched,
    message::Message,
    network::Identity,
    position::{LogVersion, Position},
    reader::{Known, Protocol},
};
use crustacean_native_database::message::{NO_COMMITS, NO_SPAN, NOBODY};
use crustacean_native_redwood::{
    ground::Ground,
    store::{Pantry, Sizes},
};
use crustacean_native_worker::{
    log::{
        deadline::{Limit, within},
        engine::{Engine, Memory as MemoryEngine, Redwood},
        keeper::Sheet,
    },
    storage::{
        archive::{Facts, Shelves},
        gauges::Gauges,
        intake::Batch,
        ledger::Ledger,
        memory::Memory,
        reads::Question,
        rounds::{LogEnd, Rounds},
        rows::{self, Book},
        server::Server,
        state::{Purse, State, Update, every_key},
        territory::{Fetcher, Reeve},
        vault::Vault,
        watching::{Call, Hall},
    },
};
use crustacean_redwood_pager::platform::Presence;
use crustacean_runtime::{
    assertion::{Surroundings, install},
    eventual::Eventual,
    host::Host,
    priority::Priority,
    trigger::Trigger,
};
use crustacean_storage::{
    page::PAGE_SIZE,
    ring,
    table::{Limits, Order},
};
use crustacean_storage_server::{
    arriving::Arriving,
    core::Pull,
    durability::make_durable,
    intake::{self, take_update},
    meters::Scales,
    recollection::{Recollection, recollect},
    sample::Sampling,
};
use crustacean_wire::{
    interface::storage::{GetKeyRequest, GetKeyValuesRequest, GetValueRequest, WatchValueRequest},
    reply::ReplyPromise,
    uid::Uid,
};
use machine::{Dice, Machine, for_each_seed};

const LIMITS: intake::Limits = intake::Limits {
    queue_bytes: 1_500_000_000,
    spare_bytes: 1_000_000,
    spare_versions: 20_000_000,
};
const FIRST: Version = Version(1_000);
const SEEDS: u64 = 200;
const PAGE: i64 = PAGE_SIZE as i64;
const ID: Uid = Uid {
    first: 11,
    second: 22,
};
const SIZES: Sizes = Sizes {
    page: 8192,
    extent: 1 << 20,
    growth_pages: 100,
    cleanup_window: 0,
};
const FILES: ring::Tuning = ring::Tuning {
    extension: 10 * PAGE,
    shrinkage: 20 * PAGE,
    longest_truncate: 40 * PAGE,
    hard_limit: 8 * PAGE,
    removal_step: 4 * PAGE,
    removal_interval: 1.0,
    alarming_size: None,
};
const SAMPLING: Sampling = Sampling {
    overhead: 100,
    factor: 3,
    least_probability: 0.0,
};
const SCALES: Scales = Scales {
    seconds: 120.0,
    per_kilosecond: 1000.0 / 120.0,
    written: 1000,
    operations: 100,
    read: 1000,
    reads: 100,
};

impl Ground for Machine {
    fn presence(&self, path: &str) -> Presence {
        match self.file_names().iter().any(|name| name == path) {
            true => Presence::Existing,
            false => Presence::Absent,
        }
    }
}

#[derive(Clone, Copy)]
enum Kind {
    Memory,
    Redwood(Pantry),
    Held,
}

struct Nothing;

impl<H: Host> Fetcher<H> for Nothing {
    fn fetch(
        self: Rc<Self>,
        _: &Rc<State<H>>,
        _: &KeyRange,
        _: Weak<Arriving<Update>>,
    ) -> Eventual<()> {
        Eventual::ready(())
    }
}

struct Tape {
    machine: Machine,
    messages: RefCell<BTreeMap<LogVersion, Message<Sheet>>>,
    end: Cell<Version>,
    grown: Trigger,
    popped: Cell<Version>,
}

impl Tape {
    fn new(machine: Machine) -> Rc<Self> {
        Rc::new(Self {
            machine,
            messages: RefCell::default(),
            end: Cell::new(Version(1)),
            grown: Trigger::default(),
            popped: Cell::default(),
        })
    }

    fn moved_to(&self, machine: Machine) -> Rc<Self> {
        Rc::new(Self {
            machine,
            messages: RefCell::new(self.messages.take()),
            end: self.end.clone(),
            grown: Trigger::default(),
            popped: self.popped.clone(),
        })
    }

    fn record(&self, version: Version, changes: &[Change]) {
        let bodies = changes.iter().map(|change| Bytes::from(change).to_vec());
        self.record_bodies(version, bodies);
    }

    fn record_bodies(&self, version: Version, bodies: impl Iterator<Item = Vec<u8>>) {
        let mut messages = self.messages.borrow_mut();
        let protocol = [&[11][..], &0x0FDB00B073000000_u64.to_le_bytes()].concat();
        let bodies = [protocol].into_iter().chain(bodies);
        bodies.zip(1..).for_each(|(body, sub)| {
            let place = LogVersion { version, sub };
            messages.insert(place, Message::compose(sub, &[], &body));
        });
        self.end.set(version.next());
    }

    fn play(self: &Rc<Self>, begin: Version) -> Shared<Sheet> {
        Rc::new(Player {
            tape: self.clone(),
            place: Cell::new(LogVersion::start_of(begin)),
            end: Rc::new(Cell::new(begin)),
        })
    }
}

impl LogEnd for Tape {
    fn pop(&self, before: Version) {
        let kept = LogVersion::start_of(before);
        let mut messages = self.messages.borrow_mut();
        messages.retain(|place, _| *place >= kept);
        self.popped.set(before);
    }
}

struct Player {
    tape: Rc<Tape>,
    place: Cell<LogVersion>,
    end: Rc<Cell<Version>>,
}

impl Player {
    fn next(&self) -> Option<(LogVersion, Message<Sheet>)> {
        let messages = self.tape.messages.borrow();
        let end = LogVersion::start_of(self.end.get());
        let mut ahead = (self.place.get() < end)
            .then(|| messages.range(self.place.get()..end))
            .into_iter()
            .flatten();
        ahead
            .next()
            .map(|(place, message)| (*place, message.clone()))
    }
}

impl Cursor<Sheet> for Player {
    fn position(&self) -> Position {
        let end = LogVersion::start_of(self.end.get());
        self.next()
            .map_or(Position::Clear(end), |(place, _)| Position::Message(place))
    }
    fn message(&self) -> Option<Message<Sheet>> {
        self.next().map(|(_, message)| message)
    }
    fn protocol(&self) -> Protocol {
        Protocol::default()
    }
    fn set_protocol(&self, _: Protocol) {}
    fn advance(&self) {
        self.place.set(self.position().version().successor());
    }
    fn advance_to(&self, target: LogVersion) {
        self.place.set(target);
    }
    fn more(&self, _: Priority) -> Launched<()> {
        let (tape, end) = (self.tape.clone(), self.end.clone());
        let has_message = self.position().has_message();
        Launched::start(async move {
            while !has_message && end.get() == tape.end.get() {
                tape.grown.next().await?;
            }
            tape.machine.pause(0.0, Priority::DEFAULT_DELAY).await?;
            if !has_message {
                let ahead = tape.end.get().0 - end.get().0;
                let reached = end.get().0 + tape.machine.between(1..ahead + 1);
                end.set(Version(reached).max(FIRST.next()));
            }
            Ok(())
        })
    }
    fn failure(&self) -> Launched<()> {
        Launched::never()
    }
    fn is_active(&self) -> bool {
        true
    }
    fn is_exhausted(&self) -> bool {
        false
    }
    fn popped(&self) -> Version {
        Version(0)
    }
    fn known(&self) -> Known {
        let latest = self.tape.end.get().previous();
        Known {
            latest,
            committed: latest,
        }
    }
    fn preferred_server(&self) -> Option<Identity> {
        None
    }
    fn current_server(&self) -> Option<Identity> {
        None
    }
    fn snapshot(&self) -> Shared<Sheet> {
        Rc::new(Self {
            tape: self.tape.clone(),
            place: self.place.clone(),
            end: Rc::new(Cell::new(self.end.get())),
        })
    }
}

type Contents = BTreeMap<Bytes, Bytes>;

struct World {
    machine: Machine,
    kind: Kind,
    server: Rc<Server<Machine>>,
    tape: Rc<Tape>,
    history: BTreeMap<Version, Snapshot>,
    gate: Rc<RefCell<Promise<()>>>,
}

fn boundary(key: &[u8], value: &'static [u8]) -> Change {
    let prefix = [&b"\xff\xff/serverKeys/"[..], &rows::identity(ID), b"/"].concat();
    Change {
        kind: Kinds::SET,
        first: [&prefix, key].concat().into(),
        second: Bytes::from_static(value),
    }
}

fn mutation(dice: &Dice) -> Mutation {
    let (one, other) = (key(dice), key(dice));
    let value = |longest: u64| {
        Bytes::from(vec![
            b'a' + dice.below(3) as u8;
            dice.below(longest) as usize
        ])
    };
    match dice.below(12) {
        0 | 1 => {
            let (begin, end) = (one.clone().min(other.clone()), one.max(other));
            Mutation::ClearRange(KeyRange::new(begin, end).unwrap())
        }
        2 => Mutation::ClearRange(KeyRange::single(one)),
        3 => Mutation::Atomic {
            op: AtomicOp::Add,
            key: one,
            operand: Bytes::copy_from_slice(&dice.below(1 << 40).to_le_bytes()),
        },
        4 => Mutation::Atomic {
            op: AtomicOp::AppendIfFits,
            key: one,
            operand: value(20),
        },
        5 => Mutation::Atomic {
            op: AtomicOp::CompareAndClear,
            key: one,
            operand: value(3),
        },
        6 => Mutation::Atomic {
            op: AtomicOp::ByteMax,
            key: one,
            operand: value(5),
        },
        7 => Mutation::Set {
            key: one,
            value: value(3),
        },
        _ => Mutation::Set {
            key: one,
            value: value(300),
        },
    }
}

fn logged(mutation: &Mutation) -> Change {
    let (kind, first, second) = match mutation {
        Mutation::Set { key, value } => (Kinds::SET, key, value),
        Mutation::ClearRange(range) => (Kinds::CLEAR_RANGE, range.begin(), range.end()),
        Mutation::Atomic { op, key, operand } => {
            let code = (0..24).find(|code| AtomicOp::coded(*code) == Some(*op));
            (Kinds(code.unwrap()), key, operand)
        }
    };
    Change {
        kind,
        first: first.clone(),
        second: second.clone(),
    }
}

impl World {
    fn new(machine: Machine, kind: Kind, tape: Rc<Tape>) -> Self {
        let gate = Rc::new(RefCell::new(Promise::default()));
        gate.borrow().settle(Ok(()));
        let engine: Rc<dyn Engine> = match kind {
            Kind::Memory => Rc::new(MemoryEngine::open(
                machine.clone(),
                "storage-".into(),
                FILES,
                1 << 30,
            )),
            Kind::Held => Rc::new(Held {
                machine: machine.clone(),
                gate: gate.clone(),
                engine: Rc::new(MemoryEngine::open(
                    machine.clone(),
                    "storage-".into(),
                    FILES,
                    1 << 30,
                )),
            }),
            Kind::Redwood(pantry) => Rc::new(Redwood::open(
                machine.clone(),
                "storage.redwood-v1".into(),
                pantry,
                SIZES,
            )),
        };
        let ledger = Rc::new(Ledger::new(machine.clone(), ID));
        let gauges = Rc::new(Gauges::new(SCALES, SAMPLING, 1 << 20));
        let memory = Memory::new(|| 4, ledger.clone());
        let vault = Vault::new(machine.clone(), memory, gauges, ledger, engine);
        let state = State::new(vault, Purse::new(1 << 20)).unwrap();
        let reeve = Reeve {
            state,
            fetcher: Rc::new(Nothing),
        };
        Self {
            machine,
            kind,
            server: Server::new(ID, reeve),
            tape,
            history: BTreeMap::new(),
            gate,
        }
    }

    fn state(&self) -> &Rc<State<Machine>> {
        &self.server.state
    }

    fn found(machine: Machine, kind: Kind) -> Self {
        let world = Self::new(machine.clone(), kind, Tape::new(machine));
        let engine = world.state().vault.engine().clone();
        world.machine.wait_for(engine.opened()).unwrap();
        world.state().found_store(ID);
        world.state().versions.initial.set(FIRST);
        world.state().vault.gauges.finish_restoration();
        world.machine.wait_for(engine.commit()).unwrap();
        world
    }

    fn begin(&self) {
        let rounds = Rounds::new(self.state().clone(), self.tape.clone());
        let crew = &self.state().crew;
        crew.rely_on(async { make_durable(rounds).await.map(|never| match never {}) });
        let begin = self.state().versions.current.get().next();
        let cursor = self.tape.play(begin);
        self.server.reading.cursor.replace(Some(cursor));
        self.server.reading.registered.settle(Ok(()));
        let server = self.server.clone();
        crew.rely_on(async move {
            loop {
                let received = Rc::new(Cell::new(Pull::Waiting));
                take_update(Batch::new(server.clone(), LIMITS, received)).await?;
            }
        });
    }

    fn write(&mut self, version: Version, dice: &Dice) {
        let earlier = self.history.range(..version).next_back();
        let earlier = earlier.map(|(_, contents)| contents.clone());
        let mutations: Vec<_> = (0..dice.below(12)).map(|_| mutation(dice)).collect();
        let founding = [boundary(b"", b"1"), boundary(b"\xff\xff", b"0")];
        let founding = founding.into_iter().filter(|_| earlier.is_none());
        let changes: Vec<_> = founding.chain(mutations.iter().map(logged)).collect();
        let contents = mutations
            .iter()
            .fold(earlier.unwrap_or_default(), |contents, mutation| {
                mutation.apply(contents)
            });
        self.tape.record(version, &changes);
        self.history.insert(version, contents);
        self.tape.grown.fire();
    }

    fn contents(&self, before: Version) -> Contents {
        let earlier = self.history.range(..before).next_back();
        let rows = earlier
            .into_iter()
            .flat_map(|(_, contents)| contents.iter());
        rows.map(|row| (row.key.clone(), row.value.clone()))
            .collect()
    }

    fn cut(self) -> Self {
        let acknowledged = self.tape.popped.get().previous();
        let failure = self.state().crew.failure().outcome();
        assert_eq!(failure, None);
        self.state().crew.dismiss();
        let machine = self.machine.crash();
        let tape = self.tape.moved_to(machine.clone());
        let survivor = Self::new(machine, self.kind, tape);
        let engine = survivor.state().vault.engine().clone();
        survivor.machine.wait_for(engine.opened()).unwrap();
        let facts = Rc::new(RefCell::new(Facts::default()));
        let shelves = Shelves::new(survivor.server.reeve.clone(), facts.clone());
        let found = survivor
            .machine
            .wait_for(Box::pin(recollect(shelves)))
            .unwrap_or_else(|fault| panic!("{fault:?} {:?}", survivor.machine.errors()));
        assert_eq!(found, Recollection::Server);
        assert_eq!(facts.borrow().id, ID);
        let version = facts.borrow().version;
        assert!(version >= acknowledged, "{version:?} {acknowledged:?}");
        survivor.machine.settle();
        let survivor = Self {
            history: self.history,
            ..survivor
        };
        survivor.check(version);
        survivor
    }

    fn check(&self, version: Version) {
        let expected = self.contents(version.next());
        let all = KeyRange::until_key(b"\xff\xff".to_vec().into());
        let limits = Limits {
            rows: 1 << 20,
            bytes: 1 << 30,
        };
        let engine = self.state().vault.engine();
        let page = engine.page(&all, limits, Order::Ascending);
        let page = self.machine.wait_for(page).unwrap();
        let stored: Contents = page
            .rows
            .into_iter()
            .map(|row| (row.key, row.value))
            .collect();
        assert_eq!(stored, expected, "contents at {version:?}");
        let gauges = &self.state().vault.gauges;
        let sampled = expected.iter().filter_map(|(key, value)| {
            let amount = gauges.weigh(key, value).sampled()?;
            Some((key.clone(), amount))
        });
        let sampled: BTreeMap<Bytes, i64> = sampled.collect();
        let total: i64 = sampled.values().sum();
        assert_eq!(gauges.bytes(&all), total, "sample at {version:?}");
        let rows = engine.page(&Book::Sample.within(&all), limits, Order::Ascending);
        let rows = self.machine.wait_for(rows).unwrap().rows;
        assert_eq!(rows.len(), sampled.len(), "stored sample at {version:?}");
        if self.history.range(..=version).next().is_some() {
            assert!(self.state().ground.is_readable(&every_key()));
            assert!(self.state().is_available(&every_key()));
        }
    }
}

fn key(dice: &Dice) -> Bytes {
    Bytes::from(format!("key{:03}", dice.below(120)))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Answered,
    Refused,
}

impl World {
    fn ask<T: 'static>(&self, ask: impl FnOnce(Box<dyn FnOnce(T)>)) -> T {
        let answer = Rc::new(RefCell::new(None));
        let slot = answer.clone();
        ask(Box::new(move |reply| drop(slot.replace(Some(reply)))));
        while answer.borrow().is_none() {
            let failure = self.state().crew.failure().outcome();
            assert_eq!(failure, None);
            assert!(self.machine.step(), "a read is stuck");
        }
        answer.take().unwrap()
    }

    fn snapshot(&self, version: Version) -> Snapshot {
        let earlier = self.history.range(..=version).next_back();
        earlier.map(|(_, contents)| contents.clone()).unwrap()
    }

    fn excuse(&self, version: Version, error: ErrorCode) -> Outcome {
        let versions = &self.state().versions;
        let is_true = match error {
            ErrorCode::TRANSACTION_TOO_OLD => version < versions.oldest.get(),
            ErrorCode::FUTURE_VERSION => version > versions.current.get(),
            _ => false,
        };
        assert!(is_true, "{error:?} at {version:?}");
        Outcome::Refused
    }

    fn read(&self, dice: &Dice) -> Outcome {
        let (first, last) = (self.state().versions.oldest.get().0, self.tape.end.get().0);
        let first = (first - 1_000_000).max(FIRST.0);
        let version = Version(first + dice.below((last - first + 1_000_000) as u64) as i64);
        match dice.below(3) {
            0 => self.read_value(version, dice),
            1 => self.read_key(version, dice),
            _ => self.read_range(version, dice),
        }
    }

    fn read_value(&self, version: Version, dice: &Dice) -> Outcome {
        let key = key(dice);
        let request = GetValueRequest {
            key: key.clone(),
            version,
            tags: None,
            reply: ReplyPromise::to(ID),
            span: NO_SPAN,
            tenant: NOBODY,
            options: None,
            commit_versions: NO_COMMITS,
        };
        let reply = self.ask(|reply| self.server.read_value(Question { request, reply }));
        match reply.error {
            Some(error) => self.excuse(version, error),
            None => {
                let expected = self.snapshot(version).get(&key).cloned();
                assert_eq!(reply.value, expected, "{key:?} at {version:?}");
                Outcome::Answered
            }
        }
    }

    fn selector(dice: &Dice) -> KeySelector {
        KeySelector {
            key: key(dice),
            anchor: match dice.one_in(2) {
                true => Anchor::AfterKey,
                false => Anchor::BeforeKey,
            },
            offset: dice.below(12) as i32 - 5,
        }
    }

    fn read_key(&self, version: Version, dice: &Dice) -> Outcome {
        let selector = Self::selector(dice);
        let request = GetKeyRequest {
            selector: selector.clone(),
            version,
            tags: None,
            reply: ReplyPromise::to(ID),
            span: NO_SPAN,
            tenant: NOBODY,
            options: None,
            commit_versions: NO_COMMITS,
        };
        let reply = self.ask(|reply| self.server.read_key(Question { request, reply }));
        match reply.error {
            Some(error) => self.excuse(version, error),
            None => {
                let snapshot = self.snapshot(version);
                let expected = resolved(&selector, &snapshot);
                let found = match (reply.selector.anchor, reply.selector.offset) {
                    (Anchor::AfterKey, 0) => Some(reply.selector.key),
                    _ => None,
                };
                assert_eq!(found, expected, "{selector:?} at {version:?}");
                Outcome::Answered
            }
        }
    }

    fn read_range(&self, version: Version, dice: &Dice) -> Outcome {
        let (one, other) = (key(dice), key(dice));
        let (begin, end) = (one.clone().min(other.clone()), one.max(other));
        let rows = 1 + dice.below(40) as i32;
        let request = GetKeyValuesRequest {
            begin: KeySelector::first_at_or_after(begin.clone()),
            end: KeySelector::first_at_or_after(end.clone()),
            version,
            limit: match dice.one_in(2) {
                true => rows,
                false => -rows,
            },
            byte_limit: 1 + dice.below(4000) as i32,
            tags: None,
            reply: ReplyPromise::to(ID),
            span: NO_SPAN,
            tenant: NOBODY,
            options: None,
            commit_versions: NO_COMMITS,
        };
        let limit = request.limit;
        let reply = self.ask(|reply| self.server.read_range(Question { request, reply }));
        match reply.error {
            Some(error) => self.excuse(version, error),
            None => {
                let range = KeyRange::new(begin, end).unwrap();
                let snapshot = self.snapshot(version);
                let expected = snapshot.within(&range);
                let mut expected: Vec<_> = expected
                    .map(|row| (row.key.clone(), row.value.clone()))
                    .collect();
                if limit < 0 {
                    expected.reverse();
                }
                let found = reply.rows.0.into_iter().map(|row| (row.key, row.value));
                let found: Vec<_> = found.collect();
                assert_eq!(found, expected[..found.len()], "{range:?} at {version:?}");
                match reply.more {
                    Continuation::Exhausted => assert_eq!(found.len(), expected.len()),
                    Continuation::More => assert!(!found.is_empty()),
                }
                Outcome::Answered
            }
        }
    }
}

struct Watched {
    key: Bytes,
    value: Option<Bytes>,
    version: Version,
    answer: Rc<RefCell<Option<Result<Version, ErrorCode>>>>,
}

impl World {
    fn watch(&self, hall: &Rc<Hall<Machine>>, dice: &Dice) -> Watched {
        let current = self.state().versions.current.get();
        let version = Version(current.0 - dice.below(2_000_000) as i64).max(FIRST);
        let key = Bytes::from(format!("key{:03}", dice.below(6)));
        let value = self.snapshot(version).get(&key).cloned();
        let answer = Rc::new(RefCell::new(None));
        let slot = answer.clone();
        hall.ask(Call {
            request: WatchValueRequest {
                key: key.clone(),
                value: value.clone(),
                version,
                tags: None,
                debug_id: None,
                reply: ReplyPromise::to(ID),
                span: NO_SPAN,
                tenant: NOBODY,
            },
            reply: Box::new(move |outcome| {
                *slot.borrow_mut() = Some(outcome.map(|reply| reply.version));
            }),
        });
        Watched {
            key,
            value,
            version,
            answer,
        }
    }

    fn judge(&mut self, watched: Vec<Watched>, version: Version, census: &Census) -> Version {
        let mut version = version;
        let mut rounds = 0;
        while watched.iter().any(|watched| self.is_overdue(watched)) && rounds < 100 {
            rounds += 1;
            version = Version(version.0 + 1_000);
            self.pass(version);
            (0..500).for_each(|_| {
                self.machine.step();
            });
        }
        for watched in &watched {
            let Watched { key, version, .. } = watched;
            match *watched.answer.borrow() {
                Some(Ok(fired)) => {
                    let found = self.snapshot(fired).get(key).cloned();
                    assert_ne!(found, watched.value, "{key:?} {version:?} {fired:?}");
                    census.fired.fetch_add(1, Relaxed);
                }
                Some(Err(error)) => assert_eq!(error, ErrorCode::TIMED_OUT),
                None => assert!(!self.is_overdue(watched), "{key:?} {version:?}"),
            }
        }
        version
    }

    fn pass(&mut self, version: Version) {
        let contents = self.snapshot(version);
        self.tape.record(version, &[]);
        self.history.insert(version, contents);
        self.tape.grown.fire();
    }

    fn is_overdue(&self, watched: &Watched) -> bool {
        let current = self.snapshot(self.state().versions.current.get());
        let has_changed = current.get(&watched.key) != watched.value.as_ref();
        has_changed && watched.answer.borrow().is_none()
    }
}

fn resolved(selector: &KeySelector, snapshot: &Snapshot) -> Option<Bytes> {
    let keys: Vec<Bytes> = snapshot.iter().map(|row| row.key.clone()).collect();
    let passed = keys.partition_point(|key| match selector.anchor {
        Anchor::BeforeKey => *key < selector.key,
        Anchor::AfterKey => *key <= selector.key,
    });
    let place = passed as i64 + i64::from(selector.offset) - 1;
    usize::try_from(place)
        .ok()
        .and_then(|place| keys.get(place).cloned())
}

#[derive(Default)]
struct Census {
    survived: AtomicI64,
    answered: AtomicI64,
    refused: AtomicI64,
    fired: AtomicI64,
}

impl Census {
    fn check(&self) {
        let counts = [&self.survived, &self.answered, &self.refused, &self.fired];
        let [survived, answered, refused, fired] = counts.map(|count| count.load(Relaxed));
        eprintln!(
            "{survived} restarts with data, {answered} reads, {refused} refused, {fired} watches fired"
        );
        assert!(survived > SEEDS as i64);
        assert!(answered > 20 * SEEDS as i64);
        assert!(refused > SEEDS as i64);
        assert!(fired > SEEDS as i64);
    }
}

fn survive(seed: u64, kind: Kind, census: &Census) {
    install(Surroundings {
        catcher: |work| {
            work();
            Ok(())
        },
        witness: |rule, place| eprintln!("violated at {place}: {rule}"),
    });
    let dice = Dice::seeded(seed);
    let mut world = World::found(Machine::new(dice.clone()), kind);
    let mut version = FIRST;
    world.write(version, &dice);
    for _ in 0..3 {
        world.begin();
        let founded = world.state().versions.durable.at_least(FIRST);
        world.machine.wait_for(Box::pin(founded)).unwrap();
        let hall = Hall::open(&world.server);
        let mut watched = Vec::new();
        for _ in 0..dice.below(40) {
            version = Version(version.0 + 1 + dice.below(2_000_000) as i64);
            world.write(version, &dice);
            (0..dice.below(60)).for_each(|_| {
                world.machine.step();
            });
            for _ in 0..dice.below(3) {
                watched.push(world.watch(&hall, &dice));
            }
            for _ in 0..dice.below(4) {
                match world.read(&dice) {
                    Outcome::Answered => census.answered.fetch_add(1, Relaxed),
                    Outcome::Refused => census.refused.fetch_add(1, Relaxed),
                };
            }
        }
        if dice.one_in(2) {
            version = world.judge(watched, version, census);
        }
        drop(hall);
        world = world.cut();
        let grown = i64::from(world.state().versions.current.get() > FIRST);
        census.survived.fetch_add(grown, Relaxed);
    }
}

#[test]
fn a_store_in_memory_survives_power_cuts() {
    let census = Census::default();
    for_each_seed(1..=SEEDS, |seed| survive(seed, Kind::Memory, &census));
    census.check();
}

#[test]
fn a_redwood_store_survives_power_cuts() {
    let census = Census::default();
    for_each_seed(1..=SEEDS, |seed| {
        let pantry = Pantry::for_the_process(1 << 20);
        survive(seed, Kind::Redwood(pantry), &census);
    });
    census.check();
}

const WHOLE: Version = Version(2_000);
const DAMAGED: Version = Version(3_000);
const LATER: Version = Version(4_000);
const DAMAGES: [&[u8]; 4] = [b"", b"\0", b"\0\x01\0\0\0a", b"\0\xff\xff\xff\x7fa"];

#[derive(Debug, PartialEq)]
struct Ending {
    failure: Option<ErrorCode>,
    reached: Version,
    alarms: usize,
    is_kept: bool,
}

fn setting(key: &'static str) -> Vec<u8> {
    let change = Change {
        kind: Kinds::SET,
        first: key.into(),
        second: "value".into(),
    };
    Bytes::from(&change).to_vec()
}

impl World {
    fn ended(&self) -> Ending {
        let versions = &self.state().versions;
        let failure = || self.state().crew.failure().outcome();
        while failure().is_none() && versions.current.get() < LATER {
            assert!(self.machine.step(), "the server neither goes on nor ends");
        }
        let events = self.machine.errors();
        let alarms = events.iter().map(|event| format!("{event:?}"));
        let messages = self.tape.messages.borrow();
        Ending {
            failure: failure().and_then(|outcome| outcome.err().map(|fault| fault.code)),
            reached: versions.current.get(),
            alarms: alarms
                .filter(|event| event.contains("SSUpdateError"))
                .count(),
            is_kept: messages.keys().any(|place| place.version == DAMAGED),
        }
    }

    fn restarted(self) -> Self {
        self.state().crew.dismiss();
        let machine = self.machine.crash();
        let tape = self.tape.moved_to(machine.clone());
        let survivor = Self::new(machine, self.kind, tape);
        let engine = survivor.state().vault.engine().clone();
        survivor.machine.wait_for(engine.opened()).unwrap();
        let facts = Rc::new(RefCell::new(Facts::default()));
        let shelves = Shelves::new(survivor.server.reeve.clone(), facts);
        let found = survivor.machine.wait_for(Box::pin(recollect(shelves)));
        assert_eq!(found, Ok(Recollection::Server));
        survivor
    }
}

fn endings(body: &[u8]) -> [Ending; 2] {
    let dice = Dice::seeded(1);
    let mut world = World::found(Machine::new(dice.clone()), Kind::Memory);
    world.write(FIRST, &dice);
    world.pass(WHOLE);
    let bodies = [setting("before"), body.to_vec(), setting("behind")];
    world.tape.record_bodies(DAMAGED, bodies.into_iter());
    world.tape.record(LATER, &[]);
    world.begin();
    let first = world.ended();
    let world = world.restarted();
    world.begin();
    [first, world.ended()]
}

#[test]
fn a_damaged_message_ends_the_server_loudly_and_is_never_skipped() {
    for damage in DAMAGES {
        for ending in endings(damage) {
            println!("{damage:?}: {ending:?}");
            assert!(ending.failure.is_some());
            assert!(ending.reached < DAMAGED);
            assert_eq!(ending.alarms, 1);
            assert!(ending.is_kept);
        }
    }
    let [whole, _] = endings(&setting("between"));
    assert_eq!((whole.failure, whole.reached), (None, LATER));
}

struct Held {
    machine: Machine,
    gate: Rc<RefCell<Promise<()>>>,
    engine: Rc<dyn Engine>,
}

impl Storage for Held {
    fn set(&self, key: &[u8], value: &[u8]) {
        self.engine.set(key, value);
    }

    fn clear(&self, range: &KeyRange) {
        self.engine.clear(range);
    }

    fn commit(&self) -> Operation<()> {
        let (opened, engine) = (self.gate.borrow().promised(), self.engine.clone());
        async move {
            opened.await?;
            engine.commit().await
        }
        .boxed_local()
    }

    fn commit_within(&self, deadline: Deadline) -> Operation<()> {
        let limit = Limit {
            seconds: deadline.seconds,
            activity: deadline.activity,
        };
        within(self.machine.clone(), limit, self.commit()).boxed_local()
    }

    fn read(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.engine.read(key)
    }

    fn scan(&self, range: &KeyRange, limits: Limits) -> Operation<Vec<Row>> {
        self.engine.scan(range, limits)
    }
}

impl Engine for Held {
    fn opened(&self) -> Operation<()> {
        self.engine.opened()
    }

    fn failure(&self) -> Operation<()> {
        self.engine.failure()
    }

    fn close(&self, disposal: ring::Disposal) -> Operation<()> {
        self.engine.close(disposal)
    }

    fn bytes(&self) -> i64 {
        self.engine.bytes()
    }

    fn page(&self, range: &KeyRange, limits: Limits, order: Order) -> Operation<Scan> {
        self.engine.page(range, limits, order)
    }
}

const SETTLED: Version = Version(20_000_000);
const HELD: Version = Version(30_000_000);
const LAST: Version = Version(50_000_000);
const TEN_MINUTES: f64 = 600.0;

impl World {
    fn stored(&self, version: Version) {
        let stored = self.state().versions.durable.at_least(version);
        self.machine.wait_for(Box::pin(stored)).unwrap();
    }
}

fn holding() -> World {
    let dice = Dice::seeded(1);
    let mut world = World::found(Machine::new(dice.clone()), Kind::Held);
    world.write(FIRST, &dice);
    world.pass(SETTLED);
    world.begin();
    world.stored(FIRST);
    world.gate.replace(Promise::default());
    world.write(HELD, &dice);
    world.pass(LAST);
    let pause = world.machine.pause(TEN_MINUTES, Priority::DEFAULT_DELAY);
    world.machine.wait_for(pause).unwrap();
    assert_eq!(world.state().versions.current.get(), LAST);
    assert!(world.state().versions.durable.get() < HELD);
    assert!(world.tape.popped.get() <= HELD);
    world
}

#[test]
fn a_commit_is_not_called_stored_before_it_ends() {
    let world = holding();
    world.gate.borrow().settle(Ok(()));
    world.stored(HELD);
    world.cut();
}

#[test]
fn a_power_cut_during_a_long_commit_loses_nothing() {
    let world = holding().cut();
    world.begin();
    world.stored(HELD);
    world.cut();
}
