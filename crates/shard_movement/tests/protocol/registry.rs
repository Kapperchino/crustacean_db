use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::{KeyRange, successor},
    selector::{Anchor, KeySelector},
    version::Version,
};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
};
use crustacean_shard_movement::{
    database::{Blank, Database, Dialect, Direction, Isolation, Privilege, Selection, Transaction},
    identity::Id,
    jobs::Crew,
    keyspace::{AUDIT_RANGES, AUDIT_SERVERS, SERVER_KEYS},
    mover::{MoveRules, Mover, Readiness, Stage},
    partition::span,
    placement::{Holding, Naming, Placement, TagBook},
    records::{Checkpoint, MoveRecord, Retired},
    region_map::{Boundary, RegionMap, Rows},
    salvage::Janitor,
    tuning::Switch,
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, ready},
};

use crate::{clock::Clock, dice::Dice};

const SLOWEST_FETCH: u64 = 24;

type Table = BTreeMap<Bytes, Bytes>;

struct Commit {
    version: Version,
    touched: Vec<KeyRange>,
}

struct Shelf {
    rows: Rc<Table>,
    progress: Rc<Table>,
    version: Version,
    commits: Vec<Commit>,
    records: BTreeMap<u64, MoveRecord>,
    held: BTreeMap<(Id, usize), f64>,
    outstanding: i64,
    dead: BTreeSet<Id>,
}

struct Registry {
    clock: Clock,
    rules: MoveRules,
    cells: Vec<Bytes>,
    shelf: RefCell<Shelf>,
    crew: Crew,
    enabled: Cell<bool>,
    tampered: Cell<bool>,
    twins: RefCell<BTreeMap<Id, Bytes>>,
    pace: u64,
}

#[derive(Clone)]
pub struct FakeMover(Rc<Registry>);

pub struct FakePermit(FakeMover);

fn holds_progress(rows: &Table) -> bool {
    let is_progress = |key: &Bytes| key.starts_with(AUDIT_RANGES) || key.starts_with(AUDIT_SERVERS);
    rows.keys().any(is_progress)
}

impl Drop for FakePermit {
    fn drop(&mut self) {
        self.0.0.shelf.borrow_mut().outstanding -= 1;
    }
}

pub fn cell(place: usize) -> Bytes {
    match place {
        0 => Bytes::new(),
        _ => Bytes::from(format!("k{place:02}")),
    }
}

pub fn rules(dice: &Dice, encoded_locations: Switch) -> MoveRules {
    let rows = || 2 + dice.below(5) as i32;
    MoveRules {
        naming: [Naming::Servers, Naming::Tags][dice.below(2) as usize],
        range_rows: rows(),
        range_bytes: 10_000,
        shard_rows: rows(),
        shard_bytes: 10_000,
        audit_rows: rows(),
        audit_bytes: 10_000,
        audit_retries: 20,
        audits_before: Switch::On,
        audits_after: Switch::On,
        encoded_locations,
        added_sources: 2.0,
        ready_pause: 0.5,
        ready_timeout: 15.0,
        twin_patience: 5.0,
        removal_pause: 1.0,
        tag_skips: 1,
        mirrored_twins: Switch::Off,
        source_rows: 4 + dice.below(12) as i32,
        enabled_pause: 1.0,
        lease_pause: 5.0,
        move_severity: 1,
    }
}

impl FakeMover {
    pub fn founded(clock: Clock, rules: MoveRules, cells: usize, seeds: Vec<Boundary>) -> Self {
        let rows: Table = seeds.into_iter().map(|row| (row.key, row.value)).collect();
        let mover = Self(Rc::new(Registry {
            pace: clock.dice.below(SLOWEST_FETCH),
            cells: (0..cells).map(cell).collect(),
            clock,
            rules,
            shelf: RefCell::new(Shelf {
                rows: Rc::new(rows),
                progress: Rc::default(),
                version: Version(1),
                commits: Vec::new(),
                records: BTreeMap::new(),
                held: BTreeMap::new(),
                outstanding: 0,
                dead: BTreeSet::new(),
            }),
            crew: Crew::default(),
            enabled: Cell::new(true),
            tampered: Cell::new(false),
            twins: RefCell::default(),
        }));
        mover.note_holdings(f64::NEG_INFINITY);
        mover
    }

    pub fn disable(&self) {
        self.0.enabled.set(false);
    }

    pub fn enable(&self) {
        self.0.enabled.set(true);
    }

    pub fn write(&self, key: &[u8], value: &[u8]) {
        let row = Boundary {
            key: Bytes::copy_from_slice(key),
            value: Bytes::copy_from_slice(value),
        };
        let written = self.apply(&[Write::Set(row)]);
        written.expect("the registry takes the row");
    }

    pub fn erase(&self, key: Bytes) {
        let erased = self.apply(&[Write::Clear(KeyRange::single(key))]);
        erased.expect("the registry gives up the row");
    }

    pub fn tamper(&self, place: usize, stranger: Id) {
        self.0.tampered.set(true);
        let placement = self.placement(place);
        let sources = placement.sources.into_iter().chain([stranger]);
        let sources: Vec<Id> = sources.collect();
        let book = TagBook::new(Naming::Servers, &[]);
        let tampered = book.encode(&sources, &placement.destinations);
        let map = RegionMap::key_servers();
        let next = self.0.cells.get(place + 1).map(|key| {
            let value = Self::value_at(&self.rows(), &map, key);
            (map.place(key), value)
        });
        next.iter().for_each(|(key, value)| self.write(key, value));
        let tampered = tampered.expect("plain placements need no tags");
        self.write(&map.place(&self.0.cells[place]), &tampered);
    }

    pub fn adopted(&self) -> BTreeMap<Id, Bytes> {
        self.0.twins.borrow().clone()
    }

    pub fn kill(&self, server: Id) {
        self.0.shelf.borrow_mut().dead.insert(server);
    }

    pub fn outstanding(&self) -> i64 {
        self.0.shelf.borrow().outstanding
    }

    pub fn rows_under(&self, prefix: &[u8]) -> Vec<Boundary> {
        let rows = self.rows();
        let held = rows.iter().filter(|(key, _)| key.starts_with(prefix));
        held.map(|(key, value)| Boundary {
            key: key.clone(),
            value: value.clone(),
        })
        .collect()
    }

    pub fn mentions(&self, server: Id) -> usize {
        let encoded = server.encoded();
        let rows = self.rows();
        let named = rows
            .iter()
            .filter(|(key, value)| !value.is_empty() || !key.starts_with(SERVER_KEYS));
        named
            .filter(|(key, _)| key.windows(16).any(|part| part == encoded))
            .count()
    }

    fn rows(&self) -> Rc<Table> {
        self.0.shelf.borrow().rows.clone()
    }

    fn value_at(rows: &Table, map: &RegionMap, key: &Bytes) -> Bytes {
        let (first, place) = (map.place(&Bytes::new()), map.place(key));
        let found = rows.range(first..=place).next_back();
        found.map(|(_, value)| value.clone()).unwrap_or_default()
    }

    pub fn erased_progress(&self, map: &RegionMap, keys: &KeyRange) -> Vec<Bytes> {
        let progress = self.0.shelf.borrow().progress.clone();
        let cells = self.0.cells.iter().filter(|key| keys.contains(key));
        cells
            .map(|key| Self::value_at(&progress, map, key))
            .collect()
    }

    fn book(&self, rows: &Table) -> TagBook {
        let prefix = crustacean_shard_movement::keyspace::SERVER_TAGS;
        let badges: Vec<Boundary> = rows
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, value)| Boundary {
                key: key.clone(),
                value: value.clone(),
            })
            .collect();
        TagBook::new(self.0.rules.naming, &badges)
    }

    pub fn placement(&self, place: usize) -> Placement {
        self.placed(&self.rows(), place)
    }

    fn placed(&self, rows: &Table, place: usize) -> Placement {
        let key = &self.0.cells[place];
        let value = Self::value_at(rows, &RegionMap::key_servers(), key);
        self.book(rows)
            .decode(&value)
            .expect("the value is readable")
    }

    fn holders(rows: &Table) -> BTreeSet<Id> {
        rows.keys()
            .filter(|key| key.starts_with(SERVER_KEYS))
            .map(|key| {
                let id = key[SERVER_KEYS.len()..].first_chunk();
                Id::decoded(id.expect("the key names a server"))
            })
            .collect()
    }

    pub fn holding(&self, server: Id, place: usize) -> Holding {
        self.held(&self.rows(), server, place)
    }

    fn held(&self, rows: &Table, server: Id, place: usize) -> Holding {
        let map = RegionMap::server_keys(server);
        let value = Self::value_at(rows, &map, &self.0.cells[place]);
        Holding::decode(&value).expect("the value is readable")
    }

    pub fn check_agreement(&self) {
        let rows = self.rows();
        let holders = Self::holders(&rows);
        (0..self.0.cells.len()).for_each(|place| {
            let placement = self.placed(&rows, place);
            assert!(!placement.sources.is_empty(), "every shard has an owner");
            let placed: BTreeSet<Id> = placement.servers().into_iter().collect();
            let holding: BTreeSet<Id> = holders
                .iter()
                .copied()
                .filter(|server| self.held(&rows, *server, place).is_assigned())
                .collect();
            assert!(
                self.0.tampered.get() || placed == holding,
                "both maps agree at place {place}"
            );
        });
    }

    fn note_holdings(&self, now: f64) {
        let rows = self.rows();
        let holders = Self::holders(&rows);
        let mut held = BTreeMap::new();
        {
            let shelf = self.0.shelf.borrow();
            holders.iter().for_each(|server| {
                (0..self.0.cells.len())
                    .filter(|place| self.held(&rows, *server, *place).is_assigned())
                    .for_each(|place| {
                        let since = shelf.held.get(&(*server, place)).copied();
                        held.insert((*server, place), since.unwrap_or(now));
                    });
            });
        }
        self.0.shelf.borrow_mut().held = held;
    }

    fn has_fetched(&self, server: Id, place: usize) -> bool {
        let shelf = self.0.shelf.borrow();
        let since = shelf.held.get(&(server, place));
        let fetching = 1 + (server.first() * 7 + place as u64 + self.0.pace) % SLOWEST_FETCH;
        since.is_some_and(|since| since + fetching as f64 <= self.now())
    }

    fn places(&self, keys: &KeyRange) -> Vec<usize> {
        let cells = self.0.cells.iter().enumerate();
        cells
            .filter(|(_, key)| keys.contains(key))
            .map(|(place, _)| place)
            .collect()
    }

    fn serves(&self, server: Id, keys: &KeyRange) -> bool {
        let places = self.places(keys);
        places.iter().all(|place| self.has_fetched(server, *place))
    }

    fn apply(&self, writes: &[Write]) -> Result<Version, Fault> {
        let before = self.rows();
        let old: Vec<Placement> = (0..self.0.cells.len())
            .map(|place| self.placed(&before, place))
            .collect();
        let mut rows = before.as_ref().clone();
        writes.iter().for_each(|write| write.apply(&mut rows));
        let version = {
            let mut shelf = self.0.shelf.borrow_mut();
            shelf.version = Version(shelf.version.0 + 1);
            if holds_progress(&before) && !holds_progress(&rows) {
                shelf.progress = before.clone();
            }
            shelf.rows = Rc::new(rows);
            let version = shelf.version;
            shelf.commits.push(Commit {
                version,
                touched: writes.iter().map(Write::touched).collect(),
            });
            version
        };
        self.note_holdings(self.now());
        self.check_agreement();
        old.iter().enumerate().for_each(|(place, old)| {
            let sources = self.placement(place).sources;
            let was_alive = |id: &Id| !self.0.shelf.borrow().dead.contains(id);
            if old.sources.iter().any(was_alive) {
                sources
                    .iter()
                    .filter(|id| !old.sources.contains(id))
                    .for_each(|id| {
                        assert!(
                            self.0.tampered.get() || self.has_fetched(*id, place),
                            "a new owner has the data"
                        );
                    });
            }
        });
        Ok(version)
    }
}

#[derive(Clone)]
enum Write {
    Set(Boundary),
    Clear(KeyRange),
}

impl Write {
    fn apply(&self, rows: &mut Table) {
        match self {
            Self::Set(row) => {
                rows.insert(row.key.clone(), row.value.clone());
            }
            Self::Clear(range) => rows.retain(|key, _| !range.contains(key)),
        }
    }

    fn touched(&self) -> KeyRange {
        match self {
            Self::Set(row) => KeyRange::single(row.key.clone()),
            Self::Clear(range) => range.clone(),
        }
    }
}

struct Snapshot {
    version: Version,
    rows: Rc<Table>,
}

#[derive(Default)]
struct Draft {
    snapshot: Option<Snapshot>,
    writes: Vec<Write>,
    guards: Vec<KeyRange>,
    committed: Version,
    attempt: u64,
}

#[derive(Clone)]
pub struct FakeTransaction {
    mover: FakeMover,
    dialect: Dialect,
    draft: Rc<RefCell<Draft>>,
    recoveries: Rc<RefCell<Vec<Fault>>>,
}

impl FakeTransaction {
    pub fn recoveries(&self) -> Vec<Fault> {
        self.recoveries.borrow().clone()
    }

    fn view(&self) -> Rc<Table> {
        let mut draft = self.draft.borrow_mut();
        let shelf = self.mover.0.shelf.borrow();
        let snapshot = draft.snapshot.get_or_insert_with(|| Snapshot {
            version: shelf.version,
            rows: shelf.rows.clone(),
        });
        let rows = snapshot.rows.clone();
        match self.dialect {
            Dialect::Native => rows,
            Dialect::ReadsItsWrites => {
                let mut merged = rows.as_ref().clone();
                draft
                    .writes
                    .iter()
                    .for_each(|write| write.apply(&mut merged));
                Rc::new(merged)
            }
        }
    }

    fn guard(&self, range: KeyRange) {
        self.draft.borrow_mut().guards.push(range);
    }

    fn answer<T: Clone + 'static>(&self, value: T) -> Operation<T> {
        let clock = &self.mover.0.clock;
        match clock.storms(60) {
            true => clock.after(0.1, || Err(Fault::genuine(ErrorCode::TRANSACTION_TOO_OLD))),
            false => clock.soon(value),
        }
    }

    fn conflicts(&self) -> bool {
        let draft = self.draft.borrow();
        let shelf = self.mover.0.shelf.borrow();
        let seen = draft.snapshot.as_ref().map(|snapshot| snapshot.version);
        let overlap = |one: &KeyRange, other: &KeyRange| {
            one.begin() < other.end() && other.begin() < one.end()
        };
        shelf
            .commits
            .iter()
            .filter(|commit| Some(commit.version) > seen && seen.is_some())
            .flat_map(|commit| &commit.touched)
            .any(|touched| draft.guards.iter().any(|guard| overlap(guard, touched)))
    }

    fn settle(&self) -> Result<(), Fault> {
        let writes = self.draft.borrow().writes.clone();
        let clock = &self.mover.0.clock;
        let refused = |code| Err(Fault::genuine(code));
        match self.conflicts() || clock.storms(20) {
            true => refused(ErrorCode::NOT_COMMITTED),
            false => {
                let lost = clock.storms(30);
                if !(lost && clock.dice.one_in(2)) {
                    let version = self.mover.apply(&writes)?;
                    self.draft.borrow_mut().committed = version;
                }
                match lost {
                    true => refused(ErrorCode::COMMIT_UNKNOWN_RESULT),
                    false => Ok(()),
                }
            }
        }
    }
}

fn place_of(keys: &[Bytes], selector: &KeySelector) -> usize {
    let below = keys.partition_point(|key| match selector.anchor {
        Anchor::BeforeKey => *key < selector.key,
        Anchor::AfterKey => *key <= selector.key,
    });
    let place = below as i64 + i64::from(selector.offset) - 1;
    place.clamp(0, keys.len() as i64) as usize
}

impl Transaction for FakeTransaction {
    fn direct(&self) -> Self {
        Self {
            dialect: Dialect::Native,
            ..self.clone()
        }
    }

    fn claim(&self, _privilege: Privilege) {}

    fn hurry(&self, _priority: Priority) {}

    fn trace(&self, _id: Id) {}

    fn get(&self, key: &Bytes) -> Operation<Option<Bytes>> {
        self.guard(KeyRange::single(key.clone()));
        let value = self.view().get(key).cloned();
        self.answer(value)
    }

    fn select(&self, selection: &Selection) -> Operation<Rows> {
        let view = self.view();
        let keys: Vec<Bytes> = view.keys().cloned().collect();
        let (begin, end) = (
            place_of(&keys, &selection.begin),
            place_of(&keys, &selection.end),
        );
        let limit = selection.rows.map_or(usize::MAX, |rows| rows as usize);
        let held = &keys[begin.min(end)..end];
        let taken: Vec<&Bytes> = match selection.direction {
            Direction::Forward => held.iter().take(limit).collect(),
            Direction::Backward => held.iter().rev().take(limit).collect(),
        };
        let found: Vec<Boundary> = taken
            .iter()
            .map(|key| Boundary {
                key: Bytes::clone(key),
                value: view[*key].clone(),
            })
            .collect();
        if selection.isolation == Isolation::Serializable {
            let least = taken.iter().min().copied().unwrap_or(&selection.begin.key);
            let most = taken.iter().max().copied().unwrap_or(&selection.end.key);
            let (least, most) = match (found.len() == limit, selection.direction) {
                (true, Direction::Forward) => (least.min(&selection.begin.key), most),
                (true, Direction::Backward) => (least, most.max(&selection.end.key)),
                (false, _) => (
                    least.min(&selection.begin.key),
                    most.max(&selection.end.key),
                ),
            };
            self.guard(span(least, &successor(most)));
        }
        self.answer(match found.len() == limit {
            true => Rows::Limited(found),
            false => Rows::Complete(found),
        })
    }

    fn read_version(&self) -> Operation<Version> {
        let is_known = self.draft.borrow().snapshot.is_some();
        self.view();
        let draft = self.draft.borrow();
        let version = draft.snapshot.as_ref().map(|snapshot| snapshot.version);
        let version = version.expect("the view was taken");
        match is_known {
            true => ready(Ok(version)).boxed_local(),
            false => self.mover.0.clock.soon(version),
        }
    }

    fn set(&self, key: &Bytes, value: &Bytes) {
        self.draft.borrow_mut().writes.push(Write::Set(Boundary {
            key: key.clone(),
            value: value.clone(),
        }));
    }

    fn clear(&self, range: &KeyRange) {
        let write = Write::Clear(range.clone());
        self.draft.borrow_mut().writes.push(write);
    }

    fn guard_reads(&self, range: &KeyRange) {
        self.guard(range.clone());
    }

    fn guard_writes(&self, _range: &KeyRange) {}

    fn conflict_with_itself(&self) {}

    fn watch(&self, key: &Bytes) -> Operation<()> {
        let (mover, key) = (self.mover.clone(), key.clone());
        let seen = mover.rows().get(&key).cloned();
        async move {
            while mover.rows().get(&key) == seen.as_ref() {
                mover.pause(0.5, Priority::DEFAULT_DELAY).await?;
            }
            Ok(())
        }
        .boxed_local()
    }

    fn commit(&self) -> Operation<()> {
        let (transaction, attempt) = (self.clone(), self.draft.borrow().attempt);
        let delay = self.mover.uniform() * 0.1;
        self.mover.0.clock.after(delay, move || {
            let current = transaction.draft.borrow().attempt;
            match current == attempt {
                true => transaction.settle(),
                false => Err(Fault::CANCELLED),
            }
        })
    }

    fn committed_version(&self) -> Version {
        self.draft.borrow().committed
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.recoveries.borrow_mut().push(fault);
        match fault.code {
            ErrorCode::NOT_COMMITTED
            | ErrorCode::COMMIT_UNKNOWN_RESULT
            | ErrorCode::TRANSACTION_TOO_OLD => {
                self.reset();
                self.mover.pause(0.2, Priority::DEFAULT_DELAY)
            }
            _ => async move { Err(fault) }.boxed_local(),
        }
    }

    fn reset(&self) {
        let mut draft = self.draft.borrow_mut();
        *draft = Draft {
            attempt: draft.attempt + 1,
            ..Draft::default()
        };
    }
}

impl Database for FakeMover {
    type Transaction = FakeTransaction;

    fn begin(&self, dialect: Dialect) -> FakeTransaction {
        FakeTransaction {
            mover: self.clone(),
            dialect,
            draft: Rc::default(),
            recoveries: Rc::default(),
        }
    }

    fn spend(&self, _blank: Blank) {}
}

impl Hosted for FakeMover {
    type Host = Clock;

    fn host(&self) -> &Clock {
        &self.0.clock
    }
}

impl Mover for FakeMover {
    type Database = Self;
    type Server = Id;
    type Permit = FakePermit;

    fn database(&self) -> &Self {
        self
    }

    fn rules(&self) -> &MoveRules {
        &self.0.rules
    }

    fn trace(&self) -> Id {
        Id([1, 1])
    }

    fn is_enabled(&self) -> bool {
        self.0.enabled.get()
    }

    fn random_id(&self) -> Id {
        Id([self.random_bits(), self.random_bits()])
    }

    fn interval_id(&self) -> Id {
        Id([1, 1])
    }

    fn random_bits(&self) -> u64 {
        self.0.clock.dice.roll()
    }

    fn permit(&self, _stage: Stage) -> Operation<FakePermit> {
        let (mover, taken) = (self.clone(), self.0.clock.soon(()));
        async move {
            taken.await?;
            mover.0.shelf.borrow_mut().outstanding += 1;
            Ok(FakePermit(mover))
        }
        .boxed_local()
    }

    fn server(&self, listing: &Bytes) -> Result<Id, Fault> {
        let id = listing.first_chunk().expect("a listing names a server");
        Ok(Id::decoded(id))
    }

    fn server_id(&self, server: &Id) -> Id {
        *server
    }

    fn adopt_twin(&self, server: Id, listing: &Bytes) -> Result<(), Fault> {
        self.0.twins.borrow_mut().insert(server, listing.clone());
        Ok(())
    }

    fn twin(&self, _server: Id) -> Option<Id> {
        None
    }

    fn shard_version(
        &self,
        server: &Id,
        keys: &KeyRange,
        _readiness: Readiness,
    ) -> Operation<Version> {
        let current = self.0.shelf.borrow().version;
        let version = match self.serves(*server, keys) {
            true => current,
            false => Version(0),
        };
        self.0.clock.soon(version)
    }

    fn probe(&self, server: &Id, keys: &KeyRange) -> Operation<Option<Version>> {
        let current = self.0.shelf.borrow().version;
        let alive = !self.0.shelf.borrow().dead.contains(server);
        let serving = alive && self.serves(*server, keys);
        self.0.clock.soon(serving.then_some(current))
    }

    fn announce(&self) {}

    fn encode_move(&self, record: &MoveRecord) -> Bytes {
        let mut shelf = self.0.shelf.borrow_mut();
        let number = shelf.records.len() as u64;
        shelf.records.insert(number, record.clone());
        Bytes::copy_from_slice(&number.to_le_bytes())
    }

    fn decode_move(&self, value: &Bytes) -> Result<MoveRecord, Fault> {
        let number = value.first_chunk().expect("a record has a number");
        Ok(self.0.shelf.borrow().records[&u64::from_le_bytes(*number)].clone())
    }

    fn encode_checkpoint(&self, checkpoint: &Checkpoint) -> Bytes {
        Bytes::copy_from_slice(&checkpoint.id.encoded())
    }

    fn retire_checkpoint(&self, value: &Bytes) -> Result<Retired, Fault> {
        Ok(Retired {
            id: Id::decoded(value.first_chunk().expect("a checkpoint has an id")),
            value: value.clone(),
            description: String::new(),
        })
    }

    fn halt_distribution(&self) -> Operation<()> {
        self.0.clock.soon(())
    }

    fn metadata_entry(&self, server: Id) -> Boundary {
        let key = [b"\xff/serverMetadata/".as_slice(), &server.encoded()];
        Boundary {
            key: key.concat().into(),
            value: Bytes::from_static(b"metadata"),
        }
    }

    fn metadata_key(&self, server: Id) -> Bytes {
        self.metadata_entry(server).key
    }

    fn hashed_order(&self, servers: &[Id]) -> Vec<Id> {
        let servers: BTreeSet<Id> = servers.iter().copied().collect();
        servers.into_iter().rev().collect()
    }
}

impl Janitor for FakeMover {
    fn enlist(&self, work: LocalBoxFuture<'static, Result<(), Fault>>) {
        self.0.crew.start(work);
    }
}
