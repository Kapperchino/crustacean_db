mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use bench::{
    Bench, Letter, Mailbox, Payer, Rig, SPILL_INTERVAL, SPILL_THRESHOLD, Setup, Shelf, Tape,
    finish, frame, packet,
};
use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log::{
    commit::{Commit, Submission},
    entry::Entry,
    founding::{Founding, Notes},
    generation::{Generation, Readiness, SpillType},
    identity::LogId,
    keys::{ENCRYPTION_MODE, FORMAT, Method, RECOVERY_LOCATION},
    peek::{Patience, Peek, Reply, Request, Scope},
    pop::Pop,
    queue::Queue,
    queue_commit::Committing,
    replay::{EmptyCheck, Replay},
    restoration::{Heir, Remnant, Restoration},
    sessions::{Handoff, Turn},
    storage::Storage,
    upkeep::Upkeep,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    promise::{Promise, Promised},
    tasks::TaskId,
};
use crustacean_storage::location::Location;
use futures::FutureExt;

struct Dice(u32);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        (self.0 >> 12) as usize % sides
    }
}

const TAGS: [Tag; 4] = [
    Tag {
        locality: Locality(0),
        id: 0,
    },
    Tag {
        locality: Locality(0),
        id: 1,
    },
    Tag {
        locality: Locality::TRANSACTION_STATE,
        id: 1,
    },
    Tag {
        locality: Locality::LOG_ROUTER,
        id: 0,
    },
];

#[derive(Clone)]
struct Message {
    version: Version,
    framed: Vec<u8>,
}

#[derive(Default)]
struct Expected {
    popped: BTreeMap<Tag, Version>,
    messages: BTreeMap<Tag, Vec<Message>>,
    latest: Version,
}

#[derive(Clone, Default)]
struct Estate {
    eras: Rc<RefCell<BTreeMap<LogId, Rc<Generation<Bench>>>>>,
    resumed: Rc<RefCell<Vec<LogId>>>,
    rejoined: Rc<RefCell<Vec<LogId>>>,
    encryption: Rc<RefCell<Vec<u8>>>,
    registered: Rc<Cell<bool>>,
    left_simulation: Rc<Cell<bool>>,
}

struct Executor {
    rig: Rc<Rig>,
    estate: Estate,
}

impl Heir for Executor {
    fn adopt_encryption(&self, mode: &[u8]) {
        self.estate.encryption.replace(mode.to_vec());
    }

    fn quit_simulation(&self) {
        self.estate.left_simulation.set(true);
    }

    fn pass_on(&self) -> Operation<()> {
        unreachable!("no earlier server reads this format")
    }

    fn revive(&self, remnant: &Remnant) {
        assert_eq!(remnant.spill_type, self.rig.era.settings.spill_type);
        assert_eq!(remnant.protocol, self.rig.era.settings.protocol);
        assert_eq!((remnant.router_tags, remnant.state_tags), (2, 2));
        let era = self.rig.succeed(remnant.id);
        era.shared.registry.enroll(era.clone());
        self.estate.eras.borrow_mut().insert(remnant.id, era);
    }

    fn rejoin(&self, id: LogId) {
        let era = &self.estate.eras.borrow()[&id];
        assert!(era.stopped.is_settled());
        assert_eq!(era.marks.locality.get(), Locality(0));
        self.estate.rejoined.borrow_mut().push(id);
    }

    fn abandoned(&self) -> Operation<()> {
        Promised::never().boxed_local()
    }

    fn resume(&self, id: LogId) {
        assert!(!self.estate.registered.get());
        self.estate.resumed.borrow_mut().push(id);
    }

    fn register(&self) {
        self.estate.registered.set(true);
    }
}

struct Process {
    rig: Rc<Rig>,
    eras: BTreeMap<LogId, Rc<Generation<Bench>>>,
    loops: Vec<TaskId>,
    now: f64,
}

impl Drop for Process {
    fn drop(&mut self) {
        self.rig.era.shared.terminated.set(true);
        self.loops.iter().for_each(|task| task.cancel());
        self.rig.era.shared.registry.clear();
    }
}

struct World {
    spill_type: SpillType,
    dice: Dice,
    shelf: Rc<Shelf>,
    tape: Rc<Tape>,
    process: Process,
    expected: BTreeMap<LogId, Expected>,
    running: LogId,
    crashes: usize,
    pops_after_crashes: usize,
}

fn setup(spill_type: SpillType) -> Setup {
    Setup {
        spill_type,
        reply_bytes: 300,
        ..Setup::default()
    }
}

fn never_ending(work: impl Future<Output = Result<(), Fault>> + 'static) -> TaskId {
    TaskId::detach(
        work.map(|finished| panic!("the loop ended with {finished:?}"))
            .boxed_local(),
    )
}

impl Process {
    fn open(rig: Rig) -> Self {
        Self {
            rig: Rc::new(rig),
            eras: BTreeMap::new(),
            loops: Vec::new(),
            now: 0.0,
        }
    }

    fn admit(&mut self, id: LogId) -> Rc<Generation<Bench>> {
        let era = self.rig.succeed(id);
        era.marks.locality.set(Locality(0));
        era.shared.registry.enroll(era.clone());
        era.shared.registry.append_to_pop(id);
        self.eras.insert(id, era.clone());
        era
    }

    fn start_loops(&mut self) {
        let shared = &self.rig.era.shared;
        self.loops = vec![
            never_ending(Committing::new(shared.clone()).run()),
            never_ending(Upkeep(shared.clone()).run()),
        ];
    }

    fn found(&mut self, id: LogId, start: Version) {
        let era = self.admit(id);
        era.version.set(start);
        era.queue_committed.set(start);
        era.shared.registry.append_to_spill(id);
        finish(Founding(era.clone()).run());
        era.marks.readiness.set(Readiness::Initialized);
        era.shared.enrolled.fire();
    }

    fn restore(&mut self) {
        let estate = Estate::default();
        finish(self.restoration(&estate).run());
        self.eras = estate.eras.take();
        assert_eq!(
            estate.resumed.take(),
            Vec::from_iter(self.eras.keys().copied())
        );
        assert!(estate.registered.get());
    }

    fn dismiss_all_but(&mut self, expected: &BTreeMap<LogId, Expected>) {
        let registry = &self.rig.era.shared.registry;
        self.eras
            .extract_if(.., |id, _| !expected.contains_key(id))
            .for_each(|(id, _)| registry.remove(id));
        assert!(self.eras.keys().eq(expected.keys()));
    }

    fn restoration(&self, estate: &Estate) -> Restoration<Bench> {
        Restoration {
            shared: self.rig.era.shared.clone(),
            heir: Box::new(Executor {
                rig: self.rig.clone(),
                estate: estate.clone(),
            }),
        }
    }

    fn peek(&self, id: LogId, tag: Tag, asked: Handoff) -> Reply {
        let mailbox = Rc::new(Mailbox::default());
        finish(
            Peek {
                generation: self.eras[&id].clone(),
                request: Request {
                    tag,
                    asked,
                    patience: Patience::Refuse,
                    turn: None,
                },
                caller: Box::new(Letter(mailbox.clone())),
            }
            .run(),
        );
        let reply = mailbox.0.borrow_mut().pop().expect("the peek replies");
        reply.expect("the peek succeeds")
    }
}

impl World {
    fn new(seed: u32, spill_type: SpillType) -> Self {
        let (shelf, tape) = (Rc::new(Shelf::default()), Rc::new(Tape::default()));
        let rig = Rig::reopen(setup(spill_type), shelf.clone(), tape.clone());
        finish(EmptyCheck(rig.era.shared.clone()).run());
        finish(Notes(rig.era.shared.clone()).found());
        let mut process = Process::open(rig);
        process.start_loops();
        let running = LogId([1, 0]);
        process.found(running, Version(0));
        Self {
            spill_type,
            dice: Dice(seed),
            shelf,
            tape,
            process,
            expected: BTreeMap::from([(running, Expected::default())]),
            running,
            crashes: 0,
            pops_after_crashes: 0,
        }
    }

    fn commit(&mut self) {
        let expected = self.expected.get_mut(&self.running).expect("it runs");
        let previous = expected.latest;
        let version = Version(previous.0 + 1 + self.dice.roll(3) as i64);
        let frames: Vec<Vec<u8>> = (0..self.dice.roll(4))
            .map(|_| {
                let first = self.dice.roll(TAGS.len());
                let tags = &TAGS[first..first + 1 + self.dice.roll(TAGS.len() - first)];
                let body = vec![self.dice.roll(256) as u8; self.dice.roll(90)];
                let framed = frame(tags, &body);
                tags.iter().for_each(|tag| {
                    expected.messages.entry(*tag).or_default().push(Message {
                        version,
                        framed: framed.clone(),
                    });
                });
                framed
            })
            .collect();
        expected.latest = version;
        let commit = Commit {
            generation: self.process.eras[&self.running].clone(),
            submission: Submission {
                previous,
                version,
                known_committed: previous,
                least_known_committed: previous,
            },
            committer: Box::new(Payer {
                ledger: Rc::default(),
                messages: packet(&frames).bytes().clone(),
            }),
        };
        TaskId::detach(
            commit
                .run()
                .map(|finished| finished.expect("commits never fail"))
                .boxed_local(),
        );
    }

    fn pop(&mut self) {
        let ids: Vec<LogId> = self.expected.keys().copied().collect();
        let id = ids[self.dice.roll(ids.len())];
        let tag = TAGS[self.dice.roll(TAGS.len())];
        let expected = self.expected.get_mut(&id).expect("it is known");
        let durable = self.process.eras[&id].queue_committed.get();
        let to = Version(self.dice.roll(durable.0 as usize + 1) as i64);
        finish(
            Pop {
                generation: self.process.eras[&id].clone(),
                tag,
                to,
            }
            .request(),
        );
        let popped = expected.popped.entry(tag).or_default();
        *popped = to.max(*popped);
    }

    fn flush(&mut self) {
        if !self.process.rig.dock.flushes.borrow().is_empty() {
            self.process.rig.dock.finish(0);
        }
    }

    fn wait(&mut self) {
        let pops = self.tape.popped.borrow().len();
        self.process.now += SPILL_INTERVAL + 0.01;
        self.process.rig.era.host.advance(self.process.now);
        if self.crashes > 0 {
            self.pops_after_crashes += self.tape.popped.borrow().len() - pops;
        }
    }

    fn crash(&mut self) {
        let durable = self.process.rig.dock.durable.get();
        let written = self.tape.contents.borrow().len();
        let kept = durable + self.dice.roll(written - durable + 1);
        self.tape.contents.borrow_mut().truncate(kept);
        let answered = self.process.eras[&self.running].queue_committed.get();
        let rig = Rig::reopen(
            setup(self.spill_type),
            self.shelf.clone(),
            self.tape.clone(),
        );
        let old = std::mem::replace(&mut self.process, Process::open(rig));
        drop(old);
        self.process.restore();
        self.process.dismiss_all_but(&self.expected);
        self.forget_unfinished(answered);
        let limit = SPILL_THRESHOLD + 200;
        assert!(self.process.rig.era.shared.bytes.outstanding() < limit);
        self.process.start_loops();
        self.succeed();
        self.crashes += 1;
    }

    fn forget_unfinished(&mut self, answered: Version) {
        let restored = self.process.eras[&self.running].version.get();
        let expected = self.expected.get_mut(&self.running).expect("it ran");
        assert!(restored >= answered && restored <= expected.latest);
        expected.latest = restored;
        expected
            .messages
            .values_mut()
            .for_each(|messages| messages.retain(|message| message.version <= restored));
    }

    fn succeed(&mut self) {
        let start = self.expected[&self.running].latest.next();
        let LogId([name, salt]) = self.running;
        self.running = LogId([name + 1, salt]);
        self.process.found(self.running, start);
        let expected = Expected {
            latest: start,
            ..Expected::default()
        };
        self.expected.insert(self.running, expected);
        if self.expected.len() > 3 {
            self.retire();
        }
    }

    fn retire(&mut self) {
        if self.expected.len() > 1 {
            let (oldest, _) = self.expected.pop_first().expect("several are known");
            self.process.eras.remove(&oldest);
            self.process.rig.era.shared.registry.remove(oldest);
        }
    }

    fn check(&mut self) {
        let written: Vec<LogId> = self
            .expected
            .iter()
            .filter(|(_, expected)| expected.latest > Version(0))
            .map(|(id, _)| *id)
            .collect();
        written.into_iter().for_each(|id| {
            TAGS.iter().for_each(|tag| self.check_tag(id, *tag));
        });
    }

    fn check_tag(&mut self, id: LogId, tag: Tag) {
        let expected = &self.expected[&id];
        let latest = expected.latest;
        let popped = expected.popped.get(&tag).copied().unwrap_or_default();
        let begin = popped
            .max(self.process.eras[&id].popped(tag))
            .max(Version(self.dice.roll(latest.0 as usize + 2) as i64));
        let wanted: Vec<u8> = expected
            .messages
            .get(&tag)
            .into_iter()
            .flatten()
            .filter(|message| message.version >= begin)
            .flat_map(|message| message.framed.clone())
            .collect();
        let mut found = Vec::new();
        let mut asked = Handoff {
            begin,
            scope: Scope::Everything,
        };
        while asked.begin <= latest {
            let reply = self.process.peek(id, tag, asked);
            assert_eq!(reply.popped, None);
            found.extend(without_versions(&reply));
            asked = Handoff {
                begin: reply.end,
                scope: reply.scope,
            };
        }
        assert_eq!(found, wanted, "{id} {tag} from {begin:?}");
    }
}

fn without_versions(reply: &Reply) -> Vec<u8> {
    let bytes: Vec<u8> = reply.messages.slices().flatten().copied().collect();
    let mut rest = bytes.as_slice();
    let mut frames = Vec::new();
    while let Some(length) = rest.first_chunk().map(|length| i32::from_le_bytes(*length)) {
        let (taken, left) = match length {
            -1 => (0, 12),
            length => (4 + length as usize, 4 + length as usize),
        };
        frames.extend_from_slice(&rest[..taken]);
        rest = &rest[left..];
    }
    frames
}

fn explore(seed: u32, spill_type: SpillType) {
    let mut world = World::new(seed, spill_type);
    (0..1000).for_each(|_| {
        match world.dice.roll(40) {
            0 => world.crash(),
            1..4 => world.retire(),
            4..8 => world.wait(),
            8..12 => world.pop(),
            12..22 => world.flush(),
            _ => world.commit(),
        }
        world.check();
    });
    assert!(world.crashes > 3);
    assert!(world.pops_after_crashes > 3);
}

#[test]
fn restarts_keep_every_answered_commit_when_spilling_by_reference() {
    (1..=6).for_each(|seed| explore(seed, SpillType::Reference));
}

#[test]
fn restarts_keep_every_answered_commit_when_spilling_by_value() {
    (1..=6).for_each(|seed| explore(seed, SpillType::Value));
}

fn entry(version: i64) -> Entry {
    Entry {
        version: Version(version),
        messages: Bytes::from(vec![7; 9]),
        known_committed: Version(0),
        id: LogId([1, 1]),
    }
}

#[test]
fn a_torn_entry_is_padded_so_that_later_entries_are_found() {
    let whole = Tape::default();
    let place = entry(1).append_to(&whole);
    let length = place.end.0 as usize;
    (0..length).for_each(|kept| {
        let tape = Rc::new(Tape::default());
        entry(1).append_to(tape.as_ref());
        entry(2).append_to(tape.as_ref());
        tape.contents.borrow_mut().truncate(length + kept);
        let shared = Rig::reopen(Setup::default(), Rc::default(), tape.clone())
            .era
            .shared
            .clone();
        let replay = || {
            finish(
                Replay {
                    shared: shared.clone(),
                    recover_at: Location::START,
                    abandoned: Promised::never().boxed_local(),
                }
                .run(),
            );
        };
        replay();
        let padded = tape.contents.borrow().len();
        assert_eq!(padded == length, kept == 0);
        let third = entry(3).append_to(tape.as_ref());
        shared.queue.pop(third.start);
        replay();
        assert_eq!(tape.contents.borrow().len(), third.end.0 as usize);
        assert_eq!(tape.next_read(), third.end);
    });
}

#[test]
fn replay_is_abandoned_once_every_generation_is_removed() {
    let rig = Rig::new(Setup::default());
    entry(1).append_to(rig.tape.as_ref());
    let replay = |abandoned: Promised<()>| {
        Replay {
            shared: rig.era.shared.clone(),
            recover_at: Location::START,
            abandoned: abandoned.boxed_local(),
        }
        .run()
        .now_or_never()
        .expect("replay never suspends")
    };
    let removed = Fault::genuine(ErrorCode::WORKER_REMOVED);
    assert_eq!(replay(Promised::settled(Ok(()))), Err(removed));
    assert_eq!(replay(Promise::default().promised()), Ok(()));
}

#[test]
fn an_empty_check_refuses_a_queue_that_holds_an_entry() {
    let rig = Rig::new(Setup::default());
    let check = || {
        EmptyCheck(rig.era.shared.clone())
            .run()
            .now_or_never()
            .expect("the check never suspends")
    };
    assert_eq!(check(), Ok(()));
    entry(1).append_to(rig.tape.as_ref());
    assert_eq!(check(), Err(Fault::INTERNAL));
}

#[test]
fn founding_writes_what_a_restart_reads() {
    let rig = Rig::new(Setup {
        tags: TAGS[..2].to_vec(),
        ..Setup::default()
    });
    let era = &rig.era;
    era.marks.locality.set(Locality(3));
    era.marks.recovery_count.set(0x0102_0304_0506_0708);
    finish(Founding(era.clone()).run());
    let rows = rig.shelf.0.borrow();
    let id = era.settings.id.encoded();
    let stored = |prefix: &[u8]| {
        let key = [prefix, id.as_slice()].concat();
        rows.get(key.as_slice())
            .expect("the row is stored")
            .to_vec()
    };
    assert_eq!(stored(b"version/"), [0; 8]);
    assert_eq!(stored(b"knownCommitted/"), [0; 8]);
    assert_eq!(stored(b"Locality/"), [3]);
    assert_eq!(stored(b"LogRouterTags/"), [2, 0, 0, 0]);
    assert_eq!(stored(b"TxsTags/"), [2, 0, 0, 0]);
    assert_eq!(stored(b"DbRecoveryCount/"), [8, 7, 6, 5, 4, 3, 2, 1]);
    assert_eq!(
        stored(b"ProtocolVersion/"),
        [0, 0, 3, 0x73, 0xB0, 0, 0xDB, 0x0F]
    );
    assert_eq!(stored(b"TLogSpillType/"), [2, 0, 0, 0]);
    TAGS[..2].iter().for_each(|tag| {
        assert!(rows.contains_key(&era.keys().popped(*tag)));
        assert!(era.messages.tag(*tag).is_some());
    });
}

fn restored(rows: &[(&[u8], &[u8])], estate: &Estate) -> Result<(), Fault> {
    let process = Process::open(Rig::new(Setup::default()));
    let shelf = process.rig.shelf.clone();
    rows.iter().for_each(|(key, value)| shelf.set(key, value));
    let restoration = process.restoration(estate);
    let finished = restoration.run().now_or_never();
    finished.expect("nothing suspends on the bench")
}

#[test]
fn only_the_current_format_is_restored() {
    let estate = Estate::default();
    let removed = Fault::genuine(ErrorCode::WORKER_REMOVED);
    let unreadable = Fault::genuine(ErrorCode::WORKER_RECOVERY_FAILED);
    let format = |suffix: &str| format!("FoundationDB/LogServer/{suffix}").into_bytes();
    assert_eq!(restored(&[], &estate), Err(removed));
    assert_eq!(restored(&[(b"a", b"b")], &estate), Err(Fault::INTERNAL));
    assert_eq!(
        restored(&[(FORMAT, &format("3/1"))], &estate),
        Err(Fault::INTERNAL)
    );
    assert!(!estate.left_simulation.get());
    assert_eq!(
        restored(&[(FORMAT, &format("2/4"))], &estate),
        Err(unreadable)
    );
    assert!(estate.left_simulation.take());
    let foreign = format("4/0");
    let rows: [(&[u8], &[u8]); 3] = [
        (FORMAT, &foreign),
        (b"version/0123456789abcdef", b"unknown"),
        (b"TLogSpillType/0123456789abcdef", b"?"),
    ];
    assert_eq!(restored(&rows, &estate), Err(unreadable));
    assert!(estate.left_simulation.get());
}

#[test]
fn generations_are_restored_in_key_order_and_popped_in_version_order() {
    let founder = Rig::new(Setup::default());
    finish(Notes(founder.era.shared.clone()).found());
    founder.shelf.set(ENCRYPTION_MODE, b"1");
    [(LogId([1, 0]), 9), (LogId([2, 0]), 4)]
        .into_iter()
        .for_each(|(id, version)| {
            let era = founder.succeed(id);
            era.marks.locality.set(Locality(0));
            era.marks.recovery_count.set(7);
            era.marks.known_committed.set(Version(version - 1));
            era.version.set(Version(version));
            finish(Founding(era.clone()).run());
            era.shared.terminated.set(true);
        });
    let shelf = founder.shelf.clone();
    let process = Process::open(Rig::reopen(Setup::default(), shelf, Rc::default()));
    let shared = &process.rig.era.shared;
    let estate = Estate::default();
    finish(process.restoration(&estate).run());
    let eras = estate.eras.borrow();
    assert_eq!(*estate.rejoined.borrow(), [LogId([1, 0]), LogId([2, 0])]);
    assert_eq!(*estate.encryption.borrow(), b"1");
    let next = shared.registry.next_to_pop().expect("one is oldest");
    assert_eq!(next.settings.id, LogId([2, 0]));
    let era = &eras[&LogId([1, 0])];
    assert_eq!(era.marks.recovery_count.get(), 7);
    assert_eq!(era.marks.durably_spilled.get(), Version(9));
    assert_eq!(era.marks.known_committed.get(), Version(8));
    assert_eq!(era.queue_committed.get(), Version(9));
    assert!(era.recovery.complete.is_settled());
    shared.registry.clear();
}

#[test]
fn a_dropped_generation_erases_its_own_rows_only() {
    let rig = Rig::new(Setup::default());
    let rows = |rig: &Rig| rig.shelf.0.borrow().len();
    finish(Notes(rig.era.shared.clone()).found());
    finish(Founding(rig.era.clone()).run());
    let kept = rows(&rig);
    let doomed = rig.succeed(LogId([1, 0]));
    doomed.marks.locality.set(Locality(0));
    doomed.record(Version(3), &packet(&[frame(&TAGS[..1], b"abc")]));
    finish(Founding(doomed.clone()).run());
    TAGS.iter().for_each(|tag| {
        let keys = doomed.keys();
        let spilled = [Method::ByValue, Method::ByReference]
            .map(|method| keys.spilled(method, *tag, Version(i64::MAX)));
        [keys.popped(*tag)]
            .into_iter()
            .chain(spilled)
            .for_each(|key| rig.shelf.set(&key, &[0; 8]));
    });
    let location = [RECOVERY_LOCATION, &doomed.settings.id.encoded()].concat();
    rig.shelf.set(&location, &[0; 16]);
    let turn = Turn {
        session: LogId([7, 7]),
        number: 1,
    };
    let handoff = Handoff {
        begin: Version(0),
        scope: Scope::Everything,
    };
    let waiting = doomed
        .sessions
        .enter(turn, TAGS[0], handoff, 0.0)
        .expect("the turn is next in line");
    assert!(rows(&rig) > kept + TAGS.len());
    assert!(rig.era.shared.bytes.outstanding() > 0);
    drop(doomed);
    let ended = waiting.outcome().expect("the session ended");
    assert_eq!(ended.map_err(|fault| fault.code), Err(ErrorCode::TIMED_OUT));
    assert_eq!(rows(&rig), kept);
    assert_eq!(rig.era.shared.bytes.outstanding(), 0);
    let spared = rig.succeed(LogId([1, 0]));
    finish(Founding(spared.clone()).run());
    rig.era.shared.terminated.set(true);
    drop(spared);
    assert!(rows(&rig) > kept);
}

#[test]
fn rows_wait_for_the_storage_lock() {
    let rig = Rig::new(Setup::default());
    let shared = rig.era.shared.clone();
    let held = shared
        .storage_lock
        .clone()
        .take(1, shared.host.priority())
        .now_or_never()
        .expect("the lock is free")
        .expect("the lock is granted");
    let mut write = Notes(shared).found().boxed_local();
    assert!((&mut write).now_or_never().is_none());
    assert!(rig.shelf.0.borrow().is_empty());
    drop(held);
    assert_eq!(write.now_or_never(), Some(Ok(())));
    let format = rig.shelf.0.borrow().get(b"Format".as_slice()).cloned();
    assert_eq!(format, Some("FoundationDB/LogServer/3/0".into()));
}
