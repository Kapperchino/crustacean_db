mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    ffi::CStr,
    rc::{Rc, Weak},
};

use bench::{Bench, Dice, shown, store::Store};
use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    assignment::{Assignment, Era},
    change::{Change, Decoded, Kind},
    config::{Config, Ranges, packed_number, unpacked_version},
    database::{Database, Dialect, Privilege, Transaction},
    keys::{self, WorkerStatus},
    messages::{Audience, Backlog, Message, Moment},
    progress::Epoch,
    pull::Puller,
    services::{
        Cluster, Container, Cursor, Gauged, Keyring, LogFile, LogName, Logs, Peeked, Recovery,
    },
    shift::Shift,
    state::{Knobs, Pausing, Pulling, State},
    uid::Uid,
    watch::{Presence, Until, WORKER_REMOVED, observe, watch_for_displacement},
    wire::Writer,
    worker::Worker,
};
use crustacean_core::{
    key::KeyRange,
    tag::{Locality, Tag},
    version::Version,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Operation},
    promise::Promised,
    trigger::Trigger,
};
use futures::FutureExt;

const BLOCK_BYTES: i32 = 300;
const BUFFER_BYTES: i64 = 100;
const SEAL: u8 = 0x5a;
const WORKER: Uid = Uid([7, 8]);
const RECRUITED: Epoch = Epoch(5);

#[derive(Default)]
struct Journal {
    messages: Vec<Message>,
    known_committed: i64,
    latest: i64,
    popped: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Release {
    Cursor,
    Read,
    Committed,
}

type Released = Rc<RefCell<Vec<Release>>>;

struct Lease {
    released: Released,
    release: Release,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.released.borrow_mut().push(self.release);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Proxies {
    Reachable,
    Silent,
}

#[derive(Clone)]
struct Shared {
    released: Released,
    proxies: Rc<Cell<Proxies>>,
    bench: Bench,
    store: Store,
    journal: Rc<RefCell<Journal>>,
    grown: Rc<Trigger>,
    changed: Rc<Trigger>,
    epoch: Rc<Cell<u64>>,
    connections: Rc<Cell<u64>>,
    received: Rc<RefCell<Buffer>>,
    files: Rc<RefCell<BTreeMap<Uid, Vec<File>>>>,
    finished: Rc<Cell<Option<Epoch>>>,
}

#[derive(Clone)]
struct File {
    name: LogName,
    bench: Bench,
    contents: Rc<RefCell<Vec<u8>>>,
    closed: Rc<Cell<bool>>,
}

impl LogFile for File {
    fn name(&self) -> String {
        format!("log,{},{}", self.name.begin.0, self.name.end.0)
    }

    fn size(&self) -> i64 {
        self.contents.borrow().len() as i64
    }

    fn append(&self, contents: Bytes) -> Operation<()> {
        self.contents.borrow_mut().extend_from_slice(&contents);
        match self.bench.dice.one_in(5) {
            true => self.bench.soon(),
            false => Promised::settled(Ok(())).boxed_local(),
        }
    }

    fn finish(&self) -> Operation<()> {
        self.closed.set(true);
        self.bench.soon()
    }
}

#[derive(Clone)]
struct Folder {
    job: Uid,
    shared: Shared,
}

impl Container for Folder {
    type File = File;

    fn create(&self, name: LogName) -> Operation<File> {
        let file = File {
            name,
            bench: self.shared.bench.clone(),
            contents: Rc::default(),
            closed: Rc::default(),
        };
        let mut files = self.shared.files.borrow_mut();
        files.entry(self.job).or_default().push(file.clone());
        let pause = self.shared.bench.soon();
        async move { pause.await.map(|()| file) }.boxed_local()
    }
}

struct Key;

impl Keyring for Key {
    fn open(&self, sealed: &Bytes) -> Result<Bytes, Fault> {
        Ok(sealed[1..].iter().map(|byte| byte ^ SEAL).collect())
    }
}

#[derive(Clone)]
struct Connection {
    number: u64,
    shared: Shared,
}

impl PartialEq for Connection {
    fn eq(&self, other: &Self) -> bool {
        self.number == other.number
    }
}

impl Logs for Connection {
    type Cursor = Peek;

    fn oldest_epoch(&self) -> Epoch {
        RECRUITED
    }

    fn peek(&self, from: Version, _tag: Tag) -> Peek {
        Peek {
            shared: self.shared.clone(),
            reached: Rc::new(Cell::new(from)),
            chunk: Rc::default(),
            _lease: self.shared.lease(Release::Cursor),
        }
    }

    fn pop(&self, through: Version, _tag: Tag) {
        let mut journal = self.shared.journal.borrow_mut();
        assert!(through.0 <= journal.known_committed.max(journal.popped));
        journal.popped = journal.popped.max(through.0);
    }
}

#[derive(Clone, Default)]
struct Buffer(Rc<()>);

#[derive(Default)]
struct Chunk {
    waiting: Vec<Message>,
    delivered: usize,
}

struct Peek {
    shared: Shared,
    reached: Rc<Cell<Version>>,
    chunk: Rc<RefCell<Chunk>>,
    _lease: Lease,
}

impl Peek {
    fn fetch(shared: &Shared, reached: &Cell<Version>, chunk: &RefCell<Chunk>) -> usize {
        let journal = shared.journal.borrow();
        let from = reached.get().max(Version(journal.popped + 1));
        let through = (from.0 + shared.bench.dice.below(60) as i64).min(journal.latest);
        let waiting: Vec<Message> = journal
            .messages
            .iter()
            .filter(|message| (from.0..=through).contains(&message.at.version.0))
            .cloned()
            .collect();
        reached.set(Version(from.0.max(through + 1)));
        let fetched = waiting.len();
        chunk.replace(Chunk {
            waiting,
            delivered: 0,
        });
        (reached.get().0 - from.0) as usize + fetched
    }
}

impl Cursor for Peek {
    type Chunk = Buffer;

    fn more(&self) -> Operation<()> {
        let (shared, reached) = (self.shared.clone(), self.reached.clone());
        let chunk = self.chunk.clone();
        let lease = shared.lease(Release::Read);
        async move {
            let _lease = lease;
            shared.bench.soon().await?;
            while Self::fetch(&shared, &reached, &chunk) == 0 {
                shared.grown.next().await?;
            }
            Ok(())
        }
        .boxed_local()
    }

    fn peeked(&self, previous: &Buffer) -> Peeked<Buffer> {
        let chunk = self.chunk.borrow();
        let received = self.shared.received.borrow();
        match (
            chunk.waiting.len() - chunk.delivered,
            Rc::ptr_eq(&previous.0, &received.0),
        ) {
            (0, _) => Peeked::Exhausted,
            (_, true) => Peeked::SameChunk,
            (_, false) => Peeked::NewChunk {
                chunk: received.clone(),
                bytes: BUFFER_BYTES,
            },
        }
    }

    fn take(&self, _chunk: &Buffer) -> Message {
        let mut chunk = self.chunk.borrow_mut();
        chunk.delivered += 1;
        chunk.waiting[chunk.delivered - 1].clone()
    }

    fn reached(&self) -> Version {
        self.reached.get()
    }

    fn known_committed(&self) -> Version {
        Version(self.shared.journal.borrow().known_committed)
    }
}

impl Cluster for Shared {
    type Host = Bench;
    type Database = Store;
    type Logs = Connection;
    type Container = Folder;
    type Keyring = Key;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn database(&self) -> &Store {
        &self.store
    }

    fn recovery(&self) -> Recovery {
        Recovery::Reached {
            epoch: Epoch(self.epoch.get()),
            stage: 7,
        }
    }

    fn log_servers(&self) -> Bytes {
        Bytes::from_static(b"log servers")
    }

    fn changed(&self) -> Operation<()> {
        self.changed.next().boxed_local()
    }

    fn logs(&self) -> Option<Connection> {
        self.connections.set(self.connections.get() + 1);
        Some(Connection {
            number: self.connections.get(),
            shared: self.clone(),
        })
    }

    fn known_committed(&self) -> Operation<Version> {
        let version = Version(self.journal.borrow().known_committed);
        let answer = match self.proxies.get() {
            Proxies::Reachable => self.bench.soon(),
            Proxies::Silent => Promised::never().boxed_local(),
        };
        let lease = self.lease(Release::Committed);
        async move {
            let _lease = lease;
            answer.await.map(|()| version)
        }
        .boxed_local()
    }

    fn answer_health_checks(&self) -> Operation<()> {
        Promised::never().boxed_local()
    }

    fn announce_finished(&self, epoch: Epoch) -> Operation<()> {
        self.finished.set(Some(epoch));
        self.bench.soon()
    }

    fn container(&self, job: Uid) -> Operation<Option<Folder>> {
        let folder = Folder {
            job,
            shared: self.clone(),
        };
        let pause = self.bench.soon();
        async move { pause.await.map(|()| Some(folder)) }.boxed_local()
    }

    fn keyring(&self, _sealed: &[Bytes]) -> Operation<Key> {
        let pause = self.bench.soon();
        async move { pause.await.map(|()| Key) }.boxed_local()
    }

    fn expose(&self, _gauged: Weak<dyn Gauged>) {}
}

impl Shared {
    fn new(bench: &Bench) -> Self {
        Self {
            released: Rc::default(),
            proxies: Rc::new(Cell::new(Proxies::Reachable)),
            bench: bench.clone(),
            store: Store::new(bench),
            journal: Rc::default(),
            grown: Rc::default(),
            changed: Rc::default(),
            epoch: Rc::new(Cell::new(RECRUITED.0)),
            connections: Rc::default(),
            received: Rc::default(),
            files: Rc::default(),
            finished: Rc::default(),
        }
    }

    fn lease(&self, release: Release) -> Lease {
        Lease {
            released: self.released.clone(),
            release,
        }
    }

    fn settle(&self) {
        let rest = self.bench.after(1.0);
        assert_eq!(self.bench.finish(&Actor::launch(rest)), Ok(()));
    }

    fn key(&self) -> Bytes {
        let key = format!("{:03}", self.bench.dice.below(200));
        match self.bench.dice.below(12) {
            0 => Bytes::from_static(b"\xff/metadataVersion"),
            1 => [b"\xff/tenant/", key.as_bytes()].concat().into(),
            2 => [b"\xff/private/", key.as_bytes()].concat().into(),
            _ => key.into(),
        }
    }

    fn change(&self) -> Change {
        let (first, second) = (self.key(), self.key());
        match self.bench.dice.below(3) {
            0 => Change::clearing(&KeyRange::covering(first, [second])),
            kind => Change {
                kind: Kind([0, 2][kind as usize - 1]),
                first,
                second: vec![b'v'; self.bench.dice.below(80) as usize].into(),
            },
        }
    }

    fn message(&self, version: i64, sub: u32) -> Message {
        let text = Bytes::from(&self.change());
        let dice = &self.bench.dice;
        let text = match dice.below(10) {
            0 => Bytes::from_static(b"\x0bprotocol"),
            1 => [Kind::SEALED.0]
                .into_iter()
                .chain(text.iter().map(|byte| byte ^ SEAL))
                .collect(),
            _ => text,
        };
        Message {
            at: Moment {
                version: Version(version),
                sub,
            },
            audience: match dice.one_in(20) {
                true => Audience::Recovery,
                false => Audience::Storage,
            },
            text,
        }
    }

    fn commit_mutations(&self) {
        let dice = &self.bench.dice;
        let version = self.journal.borrow().latest + 1 + dice.below(20) as i64;
        let messages: Vec<Message> = (1..=dice.below(5) as u32)
            .map(|sub| self.message(version, sub))
            .collect();
        let mut journal = self.journal.borrow_mut();
        journal.messages.extend(messages);
        journal.latest = version;
        let lag = dice.below(40) as i64;
        journal.known_committed = journal.known_committed.max(version - lag);
        drop(journal);
        self.grown.fire();
    }

    fn announce_jobs(&self, jobs: &[(Uid, i64)]) {
        match jobs {
            [] => self.store.clear(keys::STARTED),
            jobs => {
                let header = Writer::default()
                    .u64(0x0FDB_00B0_6201_0001)
                    .i32(jobs.len() as i32);
                let value = jobs
                    .iter()
                    .fold(header, |writer, (id, version)| {
                        id.write(writer).version(Version(*version))
                    })
                    .finish();
                self.store.set(keys::STARTED, value);
            }
        }
    }

    fn expected(&self, message: &Message, ranges: &[KeyRange]) -> Vec<Bytes> {
        let text = match message.text.first() {
            Some(23) => Key.open(&message.text).expect("the key fits"),
            _ => message.text.clone(),
        };
        let is_change = message.audience == Audience::Storage && text[0] != Kind::PROTOCOL.0;
        let change = is_change.then(|| decoded(&text).expect("the change is valid"));
        let metadata = KeyRange::single(Bytes::from_static(b"\xff/metadataVersion"));
        match change.filter(Change::is_backed_up) {
            None => Vec::new(),
            Some(change) => match change.kind {
                Kind::CLEAR_RANGE => ranges
                    .iter()
                    .chain([&metadata])
                    .map(|range| {
                        let begin = range.begin().max(&change.first).clone();
                        let end = range.end().min(&change.second).clone();
                        (begin, end)
                    })
                    .filter(|(begin, end)| begin < end)
                    .map(|(begin, end)| {
                        let range = KeyRange::new(begin, end).expect("the ends are ordered");
                        Bytes::from(&Change::clearing(&range))
                    })
                    .collect(),
                _ => ranges
                    .iter()
                    .chain([&metadata])
                    .filter(|range| range.contains(&change.first))
                    .map(|_| text.clone())
                    .collect(),
            },
        }
    }

    fn verify(&self, job: Uid, start: i64, ranges: &[KeyRange]) -> i64 {
        let files = self.files.borrow();
        let files = files.get(&job).map(Vec::as_slice).unwrap_or_default();
        let closed: Vec<&File> = files.iter().filter(|file| file.closed.get()).collect();
        assert!(files.len() - closed.len() <= 1);
        closed.windows(2).for_each(|pair| {
            assert_eq!(pair[0].name.end, pair[1].name.begin);
        });
        let journal = self.journal.borrow();
        if let Some(first) = closed.first() {
            let missed = journal
                .messages
                .iter()
                .map(|message| message.at.version.0)
                .find(|version| *version > start)
                .is_some_and(|version| version < first.name.begin.0);
            assert!(!missed, "the first file begins after the job");
        }
        closed.iter().for_each(|file| {
            let covered = file.name.begin..file.name.end;
            let expected: Vec<Record> = journal
                .messages
                .iter()
                .filter(|message| covered.contains(&message.at.version))
                .flat_map(|message| {
                    self.expected(message, ranges)
                        .into_iter()
                        .map(|text| (message.at, text))
                })
                .collect();
            let written = records(&file.contents.borrow());
            assert_eq!(joined(written), joined(expected));
        });
        closed.last().map_or(i64::MIN, |file| file.name.end.0)
    }
}

type Record = (Moment, Bytes);

fn joined(records: Vec<Record>) -> Vec<Record> {
    records.into_iter().fold(Vec::new(), |mut joined, record| {
        let merged = joined
            .last()
            .filter(|(at, _)| *at == record.0)
            .and_then(|(_, earlier)| merged_clear(earlier, &record.1));
        match merged {
            Some(text) => {
                joined.pop();
                joined.push((record.0, text));
            }
            None => joined.push(record),
        }
        joined
    })
}

fn decoded(text: &Bytes) -> Result<Change, Fault> {
    Decoded::try_from(text).map(|decoded| decoded.change)
}

fn merged_clear(earlier: &Bytes, later: &Bytes) -> Option<Bytes> {
    let (earlier, later) = (decoded(earlier).ok()?, decoded(later).ok()?);
    let is_adjacent = earlier.second == later.first
        && (earlier.kind, later.kind) == (Kind::CLEAR_RANGE, Kind::CLEAR_RANGE);
    let range = KeyRange::new(earlier.first, later.second).ok()?;
    is_adjacent.then(|| Bytes::from(&Change::clearing(&range)))
}

fn records(contents: &[u8]) -> Vec<Record> {
    contents
        .chunks(BLOCK_BYTES as usize)
        .flat_map(|block| {
            let mut rest = block
                .strip_prefix(&4110_u32.to_le_bytes())
                .expect("a header");
            let mut found = Vec::new();
            while rest.first().is_some_and(|byte| *byte != 0xff) {
                let (header, body) = rest.split_at(16);
                let version = i64::from_be_bytes(header[..8].try_into().expect("a version"));
                let sub = u32::from_be_bytes(header[8..12].try_into().expect("an index"));
                let length = i32::from_be_bytes(header[12..].try_into().expect("a length"));
                let (text, after) = body.split_at(length as usize);
                let at = Moment {
                    version: Version(version),
                    sub,
                };
                found.push((at, Bytes::copy_from_slice(text)));
                rest = after;
            }
            found
        })
        .collect()
}

fn ranges(dice: &Dice) -> Vec<KeyRange> {
    let range = |begin: &'static [u8], end: &'static [u8]| {
        KeyRange::new(Bytes::from_static(begin), Bytes::from_static(end)).expect("ordered ends")
    };
    match dice.below(3) {
        0 => vec![range(b"", b"\xff")],
        1 => vec![range(b"020", b"080")],
        _ => vec![range(b"010", b"050"), range(b"060", b"150")],
    }
}

fn knobs(dice: &Dice) -> Knobs {
    Knobs {
        lock_bytes: 1 << (12 + dice.below(8)),
        row_limit: 1000,
        block_bytes: BLOCK_BYTES,
        upload_seconds: 0.02,
        idle_pop_seconds: 0.05,
        logging_seconds: 0.1,
    }
}

fn assignment(era: Era, start: i64, id: u16) -> Assignment {
    Assignment {
        id: WORKER,
        tag: Tag {
            locality: Locality::LOG_ROUTER,
            id,
        },
        total_tags: 1,
        start: Version(start),
        era,
        recruited: RECRUITED,
        epoch: match era {
            Era::Current => RECRUITED,
            Era::Past { .. } => Epoch(4),
        },
    }
}

struct Script {
    jobs: Vec<(Uid, i64, Vec<KeyRange>)>,
}

impl Script {
    fn rolled(shared: &Shared, count: u64) -> Self {
        let dice = &shared.bench.dice;
        let jobs = (1..=count)
            .map(|id| (Uid([id, 0]), i64::MAX, ranges(dice)))
            .collect();
        Self { jobs }
    }

    fn note_ready_jobs(&mut self, shared: &Shared) {
        let latest = shared.journal.borrow().latest;
        self.jobs
            .iter_mut()
            .filter(|(job, start, _)| {
                let is_ready = shared.store.row(&Config::of(*job).all_started()).is_some();
                is_ready && *start == i64::MAX
            })
            .for_each(|(_, start, _)| *start = latest);
    }

    async fn store_ranges(&self, store: &Store) -> Result<(), Fault> {
        for (job, _, ranges) in &self.jobs {
            let transaction = store.begin(Dialect::Native);
            let key = Config::of(*job).ranges();
            let mut stored = Err(Fault::INTERNAL);
            while stored.is_err() {
                transaction.claim(Privilege::SystemKeys)?;
                transaction.claim(Privilege::LockAware)?;
                transaction.set(&key, &Bytes::from(&Ranges(ranges.clone())))?;
                stored = transaction.commit().await;
            }
        }
        Ok(())
    }
}

async fn play(shared: Shared, mut script: Script) -> Result<Vec<(Uid, i64, Vec<KeyRange>)>, Fault> {
    let bench = shared.bench.clone();
    let dice = &bench.dice;
    script.store_ranges(&shared.store).await?;
    for step in 0..300_u64 {
        match dice.below(40) {
            0 => shared.changed.fire(),
            1 => shared.store.set(
                keys::PAUSED,
                Bytes::copy_from_slice(&[b'0' + (step % 2) as u8]),
            ),
            _ => shared.commit_mutations(),
        }
        if dice.one_in(3) {
            shared.received.take();
        }
        if step == 100 {
            let latest = shared.journal.borrow().latest;
            let started: Vec<_> = script.jobs.iter().map(|job| (job.0, latest)).collect();
            shared.announce_jobs(&started);
        }
        script.note_ready_jobs(&shared);
        bench
            .pause(0.002, crustacean_runtime::priority::Priority::DEFAULT_DELAY)
            .await?;
    }
    shared.store.clear(keys::PAUSED);
    let last = shared.journal.borrow().latest;
    let is_saved = |job: &Uid| {
        let saved = shared.store.row(&Config::of(*job).saved_version());
        saved.is_some_and(|saved| unpacked_version(&saved).is_ok_and(|saved| saved.0 >= last))
    };
    while !script.jobs.iter().all(|(job, ..)| is_saved(job)) {
        shared.commit_mutations();
        script.note_ready_jobs(&shared);
        bench.after(0.01).await?;
    }
    Ok(script.jobs)
}

#[test]
fn running_backups_receive_every_mutation_once() {
    (1..=300).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let bench = Bench::new(&dice);
        let shared = Shared::new(&bench);
        let script = Script::rolled(&shared, 1 + dice.below(3));
        let duty = assignment(Era::Current, 1, 0);
        let worker = Actor::launch(Worker::serve(shared.clone(), duty, knobs(&dice)));
        let player = Actor::launch(play(shared.clone(), script));
        let jobs = bench.finish(&player).expect("the script ends");
        let latest = shared.journal.borrow().known_committed;
        jobs.iter().for_each(|(job, start, ranges)| {
            let covered = shared.verify(*job, *start, ranges);
            assert!(covered > *start && covered <= latest + 1, "seed {seed}");
            let config = Config::of(*job);
            assert_eq!(
                shared.store.row(&config.all_started()),
                Some(packed_number(1))
            );
            let files = shared.files.borrow();
            let written: i64 = files[job].iter().map(|file| file.size()).sum();
            let counted = shared.store.number(&config.log_bytes());
            assert!(counted > 0 && written > 0, "seed {seed}");
        });
        let status = shared.store.row(&keys::progress_of(WORKER));
        let status = WorkerStatus::try_from(&status.expect("progress is saved"));
        let saved = status.expect("progress is valid").version.0;
        assert!(shared.journal.borrow().popped <= saved, "seed {seed}");
        shared.epoch.set(RECRUITED.0 + 1);
        shared.changed.fire();
        assert_eq!(bench.finish(&worker), Ok(()));
        jobs.iter().for_each(|(job, start, ranges)| {
            shared.verify(*job, *start, ranges);
        });
        assert!(bench.errors().is_empty());
    });
}

#[test]
fn past_epochs_are_saved_to_their_end() {
    (1..=300).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let bench = Bench::new(&dice);
        let shared = Shared::new(&bench);
        let script = Script::rolled(&shared, 1 + dice.below(2));
        (0..60).for_each(|_| shared.commit_mutations());
        let latest = shared.journal.borrow().latest;
        shared.journal.borrow_mut().known_committed = latest;
        let start = 1 + dice.below(latest as u64 / 2) as i64;
        let last = start + dice.below((latest - start) as u64) as i64;
        let started: Vec<_> = script
            .jobs
            .iter()
            .map(|job| (job.0, dice.below(latest as u64) as i64))
            .collect();
        shared.announce_jobs(&started);
        let loaded = Actor::launch({
            let store = shared.store.clone();
            async move { script.store_ranges(&store).await.map(|()| script.jobs) }
        });
        let jobs = bench.finish(&loaded).expect("the ranges are stored");
        let era = Era::Past {
            last: Version(last),
        };
        let duty = assignment(era, start, 0);
        let worker = Actor::launch(Worker::serve(shared.clone(), duty, knobs(&dice)));
        assert_eq!(bench.finish(&worker), Ok(()));
        assert_eq!(shared.finished.get(), Some(Epoch(4)));
        let is_needed = started.iter().any(|(_, version)| *version < last);
        jobs.iter().zip(&started).filter(|_| is_needed).for_each(
            |((job, _, ranges), (_, version))| {
                let covered = shared.verify(*job, start.max(*version), ranges);
                assert_eq!(covered, last + 1, "seed {seed}");
            },
        );
        assert!(bench.errors().is_empty());
    });
}

#[test]
fn a_buffer_shared_by_two_peeks_is_counted_once() {
    let dice = Dice::seeded(1);
    let bench = Bench::new(&dice);
    let shared = Shared::new(&bench);
    let duty = assignment(Era::Current, 1, 0);
    let state = Rc::new(State::new(shared.clone(), duty, knobs(&dice)));
    state.pulling.set(Pulling::Active);
    let _pull = Actor::launch(Puller::new(state.clone()).run());
    let counted = Actor::launch(async move {
        for _ in 0..2 {
            state.logs.set(shared.logs());
            let pulled = state.backlog.len();
            while state.backlog.len() == pulled {
                shared.commit_mutations();
                shared.bench.soon().await?;
            }
        }
        Ok(state.backlog.buffered_bytes())
    });
    assert_eq!(bench.finish(&counted), Ok(BUFFER_BYTES));
}

#[test]
fn started_backups_are_numbered_from_one() {
    let dice = Dice::seeded(1);
    let bench = Bench::new(&dice);
    let shared = Shared::new(&bench);
    shared.announce_jobs(&[(Uid([7, 0]), 30), (Uid([8, 0]), 40)]);
    let duty = assignment(Era::Current, 1, 0);
    let state = State::new(shared.clone(), duty, knobs(&dice));
    let observed = observe(&Rc::new(state), Until::Known);
    assert_eq!(bench.finish(&observed), Ok(Presence::Present));
    assert_eq!(shared.store.unbound(), 1);
    let events = bench.events(c"BackupWorkerGotStartKey");
    let names: Vec<&CStr> = events[0]
        .details
        .iter()
        .map(|detail| detail.name.as_ref())
        .collect();
    assert_eq!(
        names,
        [c"BackupID1", c"Version1", c"BackupID2", c"Version2"]
    );
}

#[test]
fn room_is_given_back_by_the_message_that_ends_a_chunk() {
    let bench = Bench::new(&Dice::seeded(1));
    let backlog = Rc::new(Backlog::new(bench.clone(), 1_000));
    let kept = backlog.clone();
    let filled = Actor::launch(async move {
        for (version, bytes) in [(1, Some(10)), (2, Some(20)), (3, None), (4, Some(40))] {
            let room = match bytes {
                Some(bytes) => Some(kept.make_room(bytes).await?),
                None => None,
            };
            let at = Moment {
                version: Version(version),
                sub: 0,
            };
            let message = Message {
                at,
                audience: Audience::Storage,
                text: Bytes::from_static(b"text"),
            };
            kept.push(message, room);
        }
        Ok(())
    });
    assert_eq!(bench.finish(&filled), Ok(()));
    let mut held = vec![backlog.buffered_bytes()];
    backlog.forget_first(1);
    held.push(backlog.buffered_bytes());
    backlog.forget_first(2);
    held.push(backlog.buffered_bytes());
    backlog.forget_first(1);
    held.push(backlog.buffered_bytes());
    backlog.forget_all();
    assert_eq!(held, [70, 60, 60, 0]);
    let events = bench.events(c"BackupWorkerMemory");
    let texts: Vec<String> = events.iter().map(|event| shown(event).join(" ")).collect();
    assert_eq!(
        texts,
        [
            "Take=10 Current=0",
            "Take=20 Current=10",
            "Take=40 Current=30",
            "Release=10",
            "Release=0",
            "ReleaseAll=60",
        ]
    );
}

#[test]
fn a_displaced_worker_names_its_successor() {
    let dice = Dice::seeded(1);
    let bench = Bench::new(&dice);
    let shared = Shared::new(&bench);
    shared.epoch.set(9);
    let duty = assignment(Era::Current, 1, 0);
    let state = State::new(shared.clone(), duty, knobs(&dice));
    let watching = Actor::launch(watch_for_displacement(Rc::new(state)));
    assert_eq!(bench.finish(&watching), Err(WORKER_REMOVED));
    let events = bench.events(c"BackupWorkerDisplaced");
    let texts = shown(&events[0]);
    assert_eq!(texts[2], "BackupWorkers=log servers");
    assert_eq!(texts[3..], ["DBRecoveryCount=9", "RecoveryState=7"]);
}

fn connected() -> (Shared, Rc<State<Shared>>, Actor<()>) {
    let dice = Dice::seeded(1);
    let shared = Shared::new(&Bench::new(&dice));
    let duty = assignment(Era::Current, 1, 0);
    let state = Rc::new(State::new(shared.clone(), duty, knobs(&dice)));
    state.pulling.set(Pulling::Active);
    state.logs.set(shared.logs());
    let pull = Actor::launch(Puller::new(state.clone()).run());
    shared.settle();
    (shared, state, pull)
}

#[test]
fn logs_that_changed_before_the_wait_replace_the_cursor_before_its_read_is_given_up() {
    let (shared, state, _pull) = connected();
    state.pausing.set(Pausing::Paused);
    shared.commit_mutations();
    shared.settle();
    state.logs.set(shared.logs());
    shared.released.take();
    state.pausing.set(Pausing::Running);
    assert_eq!(*shared.released.borrow(), [Release::Cursor, Release::Read]);
}

#[test]
fn logs_that_change_during_the_wait_give_up_the_read_before_its_cursor() {
    let (shared, state, _pull) = connected();
    shared.released.take();
    state.logs.set(shared.logs());
    assert_eq!(*shared.released.borrow(), [Release::Read, Release::Cursor]);
}

#[test]
fn an_unanswered_committed_version_outlives_the_idle_shift() {
    let dice = Dice::seeded(1);
    let shared = Shared::new(&Bench::new(&dice));
    shared.proxies.set(Proxies::Silent);
    let duty = assignment(Era::Current, 1, 0);
    let patient = Knobs {
        idle_pop_seconds: 100.0,
        ..knobs(&dice)
    };
    let state = Rc::new(State::new(shared.clone(), duty, patient));
    let shift = Actor::launch(Shift::new(state.clone()).run(Presence::Absent));
    shared.settle();
    shared.released.take();
    shared.announce_jobs(&[(Uid([7, 0]), 30)]);
    shared.settle();
    assert_eq!(state.pulling.get(), Pulling::Active);
    assert!(!shared.released.borrow().contains(&Release::Committed));
    drop(shift);
    assert!(shared.released.borrow().contains(&Release::Committed));
}
