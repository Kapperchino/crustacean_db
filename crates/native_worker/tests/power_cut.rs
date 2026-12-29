#[allow(dead_code)]
#[path = "../../storage/tests/machine/mod.rs"]
mod machine;

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_log::{
    commit::{Commit, Committer, Moment, Novelty, Submission},
    facility::{Facility, Pace},
    founding::{Founding, Notes},
    generation::{Generation, Readiness, Settings, SpillType},
    identity::LogId,
    peek::{Caller, Patience, Peek, Reply, Request, Scope},
    pop::Pop,
    queue_commit::Committing,
    replay::EmptyCheck,
    restoration::{Heir, Remnant, Restoration},
    sessions::Handoff,
    shared::{Shared, Tracing, Tuning, Versioning},
    station::{Meter, Milestone, Redirection, Station},
    upkeep::Upkeep,
};
use crustacean_native_redwood::{
    ground::Ground,
    store::{Pantry, Sizes},
};
use crustacean_native_worker::log::{
    deadline::Condition,
    engine::{Engine, Memory, Redwood, failure_of, queue},
    workshop::Workshop,
};
use crustacean_redwood_pager::platform::Presence;
use crustacean_runtime::{
    crew::Crew,
    fault::Fault,
    host::{Host, Operation},
    promise::Promised,
    trigger::Watched,
};
use crustacean_storage::{checksum::Checksum, page::PAGE_SIZE, queue::DiskQueue, ring};
use futures::{FutureExt, future::select};
use machine::{Dice, Disk, Machine, for_each_seed};

const SEEDS: u64 = 60;
const PAGE: i64 = PAGE_SIZE as i64;
const SIZES: Sizes = Sizes {
    page: 8192,
    extent: 1 << 20,
    growth_pages: 100,
    cleanup_window: 0,
};
const PROTOCOL: u64 = 0x0FDB_00B0_7303_0000;
const TAGS: [Tag; 3] = [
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
        id: 0,
    },
];

const TUNING: Tuning = Tuning {
    entry_bytes: 25,
    block_bytes: 1 << 16,
    block_overhead_factor: 16.0 / 15.0,
    largest_message: 1 << 20,
    reference_batch_bytes: 1000,
    reply_bytes: 20_000,
    longest_creation: 10.0,
    pop_batch: 2,
    traced_pop_lag: 1 << 40,
    peeked_batches: 3,
    peek_memory: 1 << 20,
    router_reads: 5,
    peek_window: 4,
    logged_peeks: 5,
    peek_delay: 0.0,
    empty_peek_interval: -1.0,
    blocking_peek_timeout: 1.0,
    session_expiry: 600.0,
    session_logging_delay: 5.0,
    hard_limit: 1 << 30,
    longest_backlog: 100_000,
    spill_threshold: 40_000,
    spill_bytes: 10_000,
    versions_in_flight: 100_000_000,
    cached_versions: 10_000_000,
    recovery_memory: 60_000,
    erratic_recovery_memory: 60_000.0,
    spill_interval: 0.5,
    erratic_spill_interval: 0.5,
    longest_pull: 10.0,
    longest_pop_pause: 300.0,
    pop_tracing: Tracing::Off,
    versioning: Versioning::Scalar,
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

struct Quiet(Rc<Crew>);

impl Ground for Machine {
    fn presence(&self, path: &str) -> Presence {
        match self.file_names().iter().any(|name| name == path) {
            true => Presence::Existing,
            false => Presence::Absent,
        }
    }
}

impl Station for Quiet {
    fn count(&self, _meter: Meter, _amount: i64) {}
    fn reach(&self, _milestone: Milestone, _version: Version) {}
    fn measure_blocking(&self, _tag: Tag, _seconds: f64) {}
    fn adopt(&self, work: Operation<()>) {
        self.0.add(work);
    }
    fn pop_routers(&self, _version: Version, _known_committed: Version) {}
    fn is_removed(&self) -> bool {
        false
    }
    fn end(&self) {}
    fn redirect(&self, _tag: Tag, _to: Version) -> Redirection {
        Redirection::Unavailable
    }
}

type Era = Rc<Generation<Machine>>;

#[derive(Clone, Copy)]
enum Kind {
    Memory,
    Redwood(Pantry),
}

fn memory() -> Kind {
    Kind::Memory
}

fn redwood() -> Kind {
    Kind::Redwood(Pantry::for_the_process(1 << 20))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Honesty {
    Honest,
    Hasty,
}

struct Liar(Workshop<Machine, Machine>);

impl Facility for Liar {
    fn commit_queue(&self) -> Operation<()> {
        self.0.adopt(self.0.commit_queue());
        Promised::settled(Ok(())).boxed_local()
    }
    fn adopt(&self, work: Operation<()>) {
        self.0.adopt(work);
    }
    fn pace(&self) -> Pace {
        self.0.pace()
    }
}

struct Room {
    machine: Machine,
    engine: Rc<dyn Engine>,
    queue: Rc<DiskQueue<Machine>>,
    shared: Rc<Shared<Machine>>,
    crew: Rc<Crew>,
    condition: Rc<Watched<Condition>>,
    eras: Rc<RefCell<BTreeMap<LogId, Era>>>,
}

impl Drop for Room {
    fn drop(&mut self) {
        self.shared.terminated.set(true);
        self.crew.dismiss();
        self.eras.borrow_mut().clear();
        self.shared.registry.clear();
    }
}

fn era(shared: &Rc<Shared<Machine>>, crew: &Rc<Crew>, id: LogId, spill_type: SpillType) -> Era {
    let settings = Settings {
        id,
        router_tags: 0,
        state_tags: 1,
        tags: TAGS.into_iter().collect(),
        spill_type,
        protocol: PROTOCOL,
    };
    let station = Box::new(Quiet(crew.clone()));
    let host = shared.host.clone();
    let era = Rc::new(Generation::new(host, shared.clone(), station, settings));
    era.marks.locality.set(Locality(0));
    shared.registry.enroll(era.clone());
    era
}

struct Successor {
    shared: Rc<Shared<Machine>>,
    crew: Rc<Crew>,
    eras: Rc<RefCell<BTreeMap<LogId, Era>>>,
}

impl Heir for Successor {
    fn adopt_encryption(&self, _mode: &[u8]) {}
    fn quit_simulation(&self) {}
    fn revive(&self, remnant: &Remnant) {
        let revived = era(&self.shared, &self.crew, remnant.id, remnant.spill_type);
        self.eras.borrow_mut().insert(remnant.id, revived);
    }
    fn rejoin(&self, _id: LogId) {}
    fn abandoned(&self) -> Operation<()> {
        Promised::never().boxed_local()
    }
    fn resume(&self, _id: LogId) {}
    fn register(&self) {}
}

impl Room {
    fn open(machine: Machine, honesty: Honesty, kind: Kind) -> Self {
        let engine = match kind {
            Kind::Memory => {
                let stem = "store-".to_owned();
                Rc::new(Memory::open(machine.clone(), stem, FILES, 1 << 30)) as Rc<dyn Engine>
            }
            Kind::Redwood(pantry) => {
                let path = "store.redwood-v1".to_owned();
                Rc::new(Redwood::open(machine.clone(), path, pantry, SIZES))
            }
        };
        let pages = Checksum::Crc32c;
        let queue = queue(&machine, "queue-".to_owned(), pages, FILES);
        let crew = Rc::new(Crew::default());
        let condition = Rc::new(Watched::new(Condition::Sound));
        let workshop = Workshop {
            host: machine.clone(),
            queue: queue.clone(),
            crew: crew.clone(),
            condition: condition.clone(),
        };
        let shared = Rc::new(Shared::new(
            machine.clone(),
            TUNING,
            engine.clone(),
            queue.clone(),
            match honesty {
                Honesty::Honest => Rc::new(workshop) as Rc<dyn Facility>,
                Honesty::Hasty => Rc::new(Liar(workshop)),
            },
        ));
        Self {
            machine,
            engine,
            queue,
            shared,
            crew,
            condition,
            eras: Rc::default(),
        }
    }

    fn failure(&self) -> Operation<()> {
        select(failure_of(&self.queue), self.engine.failure())
            .map(|ended| ended.factor_first().0)
            .boxed_local()
    }

    fn wait<T: 'static>(&self, work: Operation<T>) -> T {
        self.machine.wait_for(work).expect("the work succeeds")
    }

    fn found(machine: Machine, honesty: Honesty, kind: Kind) -> Self {
        let room = Self::open(machine, honesty, kind);
        room.wait(room.engine.opened());
        room.wait(EmptyCheck(room.shared.clone()).run().boxed_local());
        room.wait(Notes(room.shared.clone()).found().boxed_local());
        room
    }

    fn restored(machine: Machine, honesty: Honesty, kind: Kind) -> Self {
        let room = Self::open(machine, honesty, kind);
        room.wait(room.engine.opened());
        let restoration = Restoration {
            shared: room.shared.clone(),
            heir: Box::new(Successor {
                shared: room.shared.clone(),
                crew: room.crew.clone(),
                eras: room.eras.clone(),
            }),
        };
        room.wait(restoration.run().boxed_local());
        room
    }

    fn work(&self) {
        self.crew.add(Committing::new(self.shared.clone()).run());
        self.crew.add(Upkeep(self.shared.clone()).run());
    }

    fn begin(&self, id: LogId, start: Version, spill_type: SpillType) -> Era {
        let era = era(&self.shared, &self.crew, id, spill_type);
        self.shared.registry.append_to_pop(id);
        self.shared.registry.append_to_spill(id);
        era.version.set(start);
        era.queue_committed.set(start);
        self.wait(Founding(era.clone()).run().boxed_local());
        era.marks.readiness.set(Readiness::Initialized);
        self.shared.enrolled.fire();
        self.eras.borrow_mut().insert(id, era.clone());
        era
    }
}

#[derive(Default)]
struct Model {
    messages: BTreeMap<Version, Vec<(Tag, Vec<u8>)>>,
    popped: BTreeMap<Tag, Version>,
    acknowledged: Rc<Cell<Version>>,
}

struct Payer {
    version: Version,
    messages: Bytes,
    acknowledged: Rc<Cell<Version>>,
}

impl Committer for Payer {
    fn messages(&self) -> Bytes {
        self.messages.clone()
    }
    fn witness(&self, _moment: Moment) {}
    fn answer(self: Box<Self>, _known_committed: Version, _novelty: Novelty) {
        self.acknowledged
            .set(self.version.max(self.acknowledged.get()));
    }
    fn refuse(self: Box<Self>, _fault: Fault) {}
}

fn frame(tag: Tag, body: &[u8]) -> Vec<u8> {
    let payload = [[0; 4].as_slice(), &1u16.to_le_bytes(), &tag.encoded(), body].concat();
    [&(payload.len() as u32).to_le_bytes(), payload.as_slice()].concat()
}

struct Mailbox(Rc<RefCell<Option<Reply>>>);

impl Caller for Mailbox {
    fn answer(self: Box<Self>, reply: Reply) {
        self.0.replace(Some(reply));
    }
    fn refuse(self: Box<Self>, fault: Fault) {
        panic!("a peek of what is there was refused with {fault:?}");
    }
}

struct World {
    dice: Dice,
    room: Room,
    spill_type: SpillType,
    honesty: Honesty,
    kind: Kind,
    running: LogId,
    models: BTreeMap<LogId, Model>,
    cuts: usize,
    survived: usize,
}

impl World {
    fn new(seed: u64, spill_type: SpillType, honesty: Honesty, kind: Kind) -> Self {
        let dice = Dice::seeded(seed);
        let room = Room::found(Machine::new(dice.clone()), honesty, kind);
        room.work();
        let running = LogId([1, seed]);
        room.begin(running, Version(1), spill_type);
        Self {
            dice,
            room,
            spill_type,
            honesty,
            kind,
            running,
            models: BTreeMap::from([(running, Model::default())]),
            cuts: 0,
            survived: 0,
        }
    }

    fn era(&self, id: LogId) -> Era {
        self.room.eras.borrow()[&id].clone()
    }

    fn commit(&mut self) {
        let era = self.era(self.running);
        let model = self.models.get_mut(&self.running).expect("it runs");
        let previous = model
            .messages
            .last_key_value()
            .map_or(era.version.get(), |(version, _)| *version);
        let version = Version(previous.0 + 1 + self.dice.below(1000) as i64);
        let messages: Vec<_> = (0..self.dice.below(4))
            .map(|_| {
                let tag = TAGS[self.dice.below(TAGS.len() as u64) as usize];
                let body = vec![self.dice.roll() as u8; self.dice.below(3000) as usize];
                (tag, body)
            })
            .collect();
        let packed = messages.iter().flat_map(|(tag, body)| frame(*tag, body));
        let commit = Commit {
            generation: era,
            submission: Submission {
                previous,
                version,
                known_committed: model.acknowledged.get(),
                least_known_committed: model.acknowledged.get(),
            },
            committer: Box::new(Payer {
                version,
                messages: packed.collect::<Vec<u8>>().into(),
                acknowledged: model.acknowledged.clone(),
            }),
        };
        model.messages.insert(version, messages);
        self.room.crew.add(commit.run());
    }

    fn pop(&mut self) {
        let ids: Vec<LogId> = self.models.keys().copied().collect();
        let id = ids[self.dice.below(ids.len() as u64) as usize];
        let tag = TAGS[self.dice.below(TAGS.len() as u64) as usize];
        let model = self.models.get_mut(&id).expect("it is known");
        let to = Version(self.dice.below(model.acknowledged.get().0 as u64 + 1) as i64);
        let popped = model.popped.entry(tag).or_default();
        *popped = to.max(*popped);
        let pop = Pop {
            generation: self.era(id),
            tag,
            to,
        };
        self.room.wait(pop.request().boxed_local());
    }

    fn cut(&mut self) {
        let survivor = self.room.machine.crash();
        let restored = Room::restored(survivor, self.honesty, self.kind);
        drop(std::mem::replace(&mut self.room, restored));
        self.models.iter_mut().for_each(|(id, model)| {
            let latest = self.room.eras.borrow()[id].version.get();
            let acknowledged = model.acknowledged.get();
            assert!(
                latest >= acknowledged,
                "{id}: {acknowledged:?} was acknowledged, the log ends at {latest:?}"
            );
            model.messages.retain(|version, _| *version <= latest);
        });
        self.check();
        self.room.work();
        let start = self.era(self.running).version.get().next();
        let LogId([number, salt]) = self.running;
        self.running = LogId([number + 1, salt]);
        self.room.begin(self.running, start, self.spill_type);
        self.models.insert(self.running, Model::default());
        self.cuts += 1;
        while self.models.len() > 3 {
            let (oldest, _) = self.models.pop_first().expect("several are known");
            self.room.eras.borrow_mut().remove(&oldest);
            self.room.shared.registry.remove(oldest);
        }
    }

    fn check(&mut self) {
        let ids: Vec<LogId> = self.models.keys().copied().collect();
        ids.into_iter()
            .for_each(|id| TAGS.iter().for_each(|tag| self.check_tag(id, *tag)));
    }

    fn check_tag(&mut self, id: LogId, tag: Tag) {
        let era = self.era(id);
        let model = &self.models[&id];
        let popped = model.popped.get(&tag).copied().unwrap_or_default();
        let begin = popped.max(era.popped(tag));
        let wanted: Vec<u8> = model
            .messages
            .range(begin..)
            .flat_map(|(_, messages)| messages)
            .filter(|(own, _)| *own == tag)
            .flat_map(|(tag, body)| frame(*tag, body))
            .collect();
        let latest = era.version.get();
        let mut found = Vec::new();
        let mut asked = Handoff {
            begin,
            scope: Scope::Everything,
        };
        while asked.begin <= latest && !model.messages.is_empty() {
            let slot = Rc::new(RefCell::new(None));
            let peek = Peek {
                generation: era.clone(),
                request: Request {
                    tag,
                    asked,
                    patience: Patience::Refuse,
                    turn: None,
                },
                caller: Box::new(Mailbox(slot.clone())),
            };
            self.room.wait(peek.run().boxed_local());
            let reply = slot.take().expect("the peek replies");
            found.extend(without_versions(&reply));
            asked = Handoff {
                begin: reply.end,
                scope: reply.scope,
            };
        }
        assert_eq!(found.len(), wanted.len(), "{id} {tag} from {begin:?}");
        assert!(found == wanted, "{id} {tag} from {begin:?}: other bytes");
        self.survived += found.len();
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

fn explore(seed: u64, spill_type: SpillType, honesty: Honesty, kind: Kind) -> World {
    let mut world = World::new(seed, spill_type, honesty, kind);
    (0..600).for_each(|_| {
        match world.dice.below(40) {
            0 => world.cut(),
            1..3 => world.pop(),
            3..20 => world.commit(),
            _ => (0..world.dice.below(30)).for_each(|_| {
                world.room.machine.step();
            }),
        }
        assert_eq!(world.room.crew.failure().outcome(), None);
    });
    world.cut();
    world
}

fn keeps_its_word(spill_type: SpillType, kind: fn() -> Kind) {
    for_each_seed(1..=SEEDS, |seed| {
        let world = explore(seed, spill_type, Honesty::Honest, kind());
        assert!(world.cuts > 3 && world.survived > 0);
    });
}

#[test]
#[should_panic(expected = "a scoped thread panicked")]
fn a_log_that_answers_before_its_sync_is_caught() {
    for_each_seed(1..=20, |seed| {
        explore(seed, SpillType::Reference, Honesty::Hasty, memory());
    });
}

#[test]
fn a_power_cut_keeps_every_acknowledged_commit_when_spilling_by_reference() {
    keeps_its_word(SpillType::Reference, memory);
    keeps_its_word(SpillType::Reference, redwood);
}

#[test]
fn a_power_cut_keeps_every_acknowledged_commit_when_spilling_by_value() {
    keeps_its_word(SpillType::Value, memory);
    keeps_its_word(SpillType::Value, redwood);
}

fn acknowledged(world: &World) -> Version {
    world.models[&world.running].acknowledged.get()
}

fn run_for(world: &World, steps: usize) {
    (0..steps).for_each(|_| {
        world.room.machine.step();
    });
}

fn a_disk_fails(seed: u64, disk: Disk, kind: Kind) {
    let mut world = World::new(seed, SpillType::Reference, Honesty::Honest, kind);
    (0..20).for_each(|_| world.commit());
    run_for(&world, 400);
    let failure = Rc::new(Cell::new(None));
    let (seen, failed) = (failure.clone(), world.room.failure());
    world.room.machine.wait_later(Box::pin(async move {
        seen.set(failed.await.err());
    }));
    world.room.machine.turn(disk);
    let before = acknowledged(&world);
    assert!(before > Version(1), "{seed}: something was acknowledged");
    run_for(&world, 5);
    let in_flight = acknowledged(&world);
    (0..20).for_each(|_| world.commit());
    run_for(&world, 400);
    assert_eq!(world.room.crew.failure().outcome(), Some(Err(Fault::IO)));
    assert_eq!(failure.get(), Some(Fault::IO));
    world.room.machine.turn(Disk::Working);
    (0..20).for_each(|_| world.commit());
    run_for(&world, 400);
    assert!(acknowledged(&world) >= in_flight);
    world.cut();
}

#[test]
fn a_failed_sync_ends_the_log_for_good() {
    for_each_seed(1..=300, |seed| {
        a_disk_fails(seed, Disk::Unsyncable, memory());
        a_disk_fails(seed, Disk::Unsyncable, redwood());
    });
}

#[test]
fn a_full_disk_ends_the_log_for_good() {
    for_each_seed(1..=300, |seed| {
        a_disk_fails(seed, Disk::Full, memory());
        a_disk_fails(seed, Disk::Full, redwood());
    });
}

const STALL: f64 = 7.0;
const TOO_LONG: f64 = 20.0;
const STEPS: usize = 1_000_000;

fn stalled(seed: u64, seconds: f64, kind: Kind) -> World {
    let mut world = World::new(seed, SpillType::Reference, Honesty::Honest, kind);
    world.room.machine.turn(Disk::Stalled { seconds });
    let before = acknowledged(&world);
    world.commit();
    let started = world.room.machine.now();
    while acknowledged(&world) == before {
        assert!(world.room.machine.step());
    }
    assert!(world.room.machine.now() - started >= seconds);
    assert_eq!(world.room.condition.get(), Condition::Degraded);
    world
}

#[test]
fn a_slow_sync_delays_the_answer_and_is_reported() {
    for_each_seed(1..=100, |seed| {
        let mut world = stalled(seed, STALL, memory());
        assert_eq!(world.room.crew.failure().outcome(), None);
        world.cut();
    });
}

#[test]
fn a_store_that_cannot_be_written_in_time_ends_the_log() {
    let late = Fault::genuine(ErrorCode::IO_TIMEOUT);
    for_each_seed(1..=100, |seed| {
        let mut world = stalled(seed, TOO_LONG, memory());
        (0..80).for_each(|_| world.commit());
        let steps = (0..STEPS)
            .take_while(|_| world.room.crew.failure().outcome().is_none())
            .filter(|_| world.room.machine.step());
        assert!(steps.count() < STEPS);
        assert_eq!(world.room.crew.failure().outcome(), Some(Err(late)));
        world.room.machine.turn(Disk::Working);
        world.cut();
    });
}
