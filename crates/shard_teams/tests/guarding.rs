mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    pin::pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};

use bench::Bench;
use bytes::Bytes;
use crustacean_backup::database::{
    Database, Dialect, Isolation, Privilege, Rows, Selection, Transaction,
};
use crustacean_core::{error::ErrorCode, key::KeyRange, selector::KeySelector, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_shard_teams::{
    fitness::{Ban, Calling},
    guarding::{Aptitude, Arrival, Listing, Neighbour, Prospects, Stores, Ward, guard},
    roster::ServerId,
    stores::{Clerk, Depot, Entries, Outdated, clear_outdated, keep_record},
    tracker::Answer,
    vitals::{Change, Health, Recorded, Vacancy, Vitals, monitor},
    wiggle::Migration,
};
use futures::{
    FutureExt,
    future::{pending, ready},
};

const OWN: ServerId = ServerId { high: 1, low: 1 };
const OTHER: ServerId = ServerId { high: 2, low: 2 };
const THIRD: ServerId = ServerId { high: 3, low: 3 };
const FRESH: i64 = 100;
const STUCK: i64 = -1000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Signal {
    Shifted,
    ShelterChanged,
    Released,
    Moved,
    SurroundingsChanged,
    StoreCondemned,
    Roused,
    QueueChanged,
}

struct Field {
    bench: Bench,
    log: RefCell<Vec<String>>,
    signals: RefCell<VecDeque<Signal>>,
    calling: Calling,
    neighbours: Vec<Neighbour>,
    listings: Vec<Listing>,
    wiggling: Option<ServerId>,
    refusals: Cell<u32>,
    sheltered: RefCell<Option<&'static str>>,
    recorded: Cell<Recorded>,
    version: Cell<i64>,
    listed: Answer,
    wanted: Answer,
    unsupported: Answer,
    outdated: RefCell<VecDeque<Vec<Outdated>>>,
    migration: Migration,
    residents: usize,
    replaced: Answer,
    arrival: Arrival,
    queue: i64,
}

impl Default for Field {
    fn default() -> Self {
        Self {
            bench: Bench::seeded(1),
            log: RefCell::default(),
            signals: RefCell::default(),
            calling: Calling::Storage,
            neighbours: Vec::new(),
            listings: vec![Listing {
                ban: Ban::None,
                address: "home".to_owned(),
            }],
            wiggling: None,
            refusals: Cell::new(0),
            sheltered: RefCell::default(),
            recorded: Cell::new(Recorded::Healthy),
            version: Cell::new(0),
            listed: Answer::Yes,
            wanted: Answer::Yes,
            unsupported: Answer::No,
            outdated: RefCell::default(),
            migration: Migration::Aggressive,
            residents: 1,
            replaced: Answer::No,
            arrival: Arrival {
                token: OWN,
                last_token: OTHER,
                address_changed: Answer::Yes,
                locality_changed: Answer::Yes,
                zone_changed: Answer::Yes,
            },
            queue: 5,
        }
    }
}

#[derive(Clone)]
struct Yard(Rc<Field>);

impl Yard {
    fn of(field: Field) -> Self {
        Self(Rc::new(field))
    }

    fn signalled(signals: &[Signal], field: Field) -> Self {
        Self::of(Field {
            signals: RefCell::new(signals.iter().copied().collect()),
            ..field
        })
    }

    fn note(&self, act: impl Into<String>) {
        self.0.log.borrow_mut().push(act.into());
    }

    fn done(&self, act: &str) -> Operation<()> {
        self.note(act);
        ready(Ok(())).boxed_local()
    }

    fn on(&self, signal: Signal) -> Operation<()> {
        let yard = self.clone();
        async move {
            let next = yard.0.signals.borrow().front().copied();
            match next == Some(signal) {
                true => {
                    yard.0.signals.borrow_mut().pop_front();
                    Ok(())
                }
                false => pending().await,
            }
        }
        .boxed_local()
    }

    fn did(&self, act: &str) -> usize {
        let log = self.0.log.borrow();
        log.iter().filter(|done| *done == act).count()
    }

    fn told(&self, kind: &str) -> usize {
        let events = self.0.bench.events.borrow();
        let matching = events
            .iter()
            .filter(|event| event.kind.to_bytes() == kind.as_bytes());
        matching.count()
    }

    fn fault_of(&self, kind: &str) -> Option<Fault> {
        let events = self.0.bench.events.borrow();
        let found = events
            .iter()
            .find(|event| event.kind.to_bytes() == kind.as_bytes());
        found.and_then(|event| event.fault)
    }
}

impl Database for Yard {
    type Transaction = Self;

    fn begin(&self, _dialect: Dialect) -> Self {
        self.clone()
    }

    fn discard_unbound(&self, _dialect: Dialect) {}
}

impl Transaction for Yard {
    fn claim(&self, _privilege: Privilege) -> Result<(), Fault> {
        Ok(())
    }
    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        let found = match (key, self.0.listed) {
            (b"listing", Answer::No) => None,
            _ => Some(Bytes::copy_from_slice(key)),
        };
        ready(Ok(found)).boxed_local()
    }
    fn property(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        ready(Ok(Some(Bytes::copy_from_slice(key)))).boxed_local()
    }
    fn glance(&self, _key: &[u8]) -> Operation<Option<Bytes>> {
        unimplemented!()
    }
    fn scan(&self, _range: &KeyRange, _rows: usize) -> Operation<Rows> {
        unimplemented!()
    }
    fn select(&self, _selection: &Selection) -> Operation<Rows> {
        unimplemented!()
    }
    fn resolve(&self, _selector: &KeySelector, _isolation: Isolation) -> Operation<Bytes> {
        unimplemented!()
    }
    fn read_version(&self) -> Operation<Version> {
        let version = self.0.version.get();
        self.0.version.set(version + FRESH);
        match version {
            ..0 => pending().boxed_local(),
            _ => ready(Ok(Version(version))).boxed_local(),
        }
    }
    fn watch(&self, _key: &[u8]) -> Operation<()> {
        unimplemented!()
    }
    fn set(&self, key: &[u8], value: &[u8]) -> Result<(), Fault> {
        let text = |bytes: &[u8]| bytes.escape_ascii().to_string();
        self.note(format!("set {} {}", text(key), text(value)));
        Ok(())
    }
    fn add(&self, _key: &[u8], _amount: i64) -> Result<(), Fault> {
        unimplemented!()
    }
    fn stamp(&self, _key: &[u8], _value: &[u8]) -> Result<(), Fault> {
        unimplemented!()
    }
    fn clear(&self, _range: &KeyRange) -> Result<(), Fault> {
        unimplemented!()
    }
    fn guard_reads(&self, _range: &KeyRange) -> Result<(), Fault> {
        unimplemented!()
    }
    fn guard_writes(&self, _range: &KeyRange) -> Result<(), Fault> {
        unimplemented!()
    }
    fn commit(&self) -> Operation<()> {
        self.done("commit")
    }
    fn committed_version(&self) -> Version {
        unimplemented!()
    }
    fn recover(&self, fault: Fault) -> Operation<()> {
        ready(Err(fault)).boxed_local()
    }
    fn reset(&self) -> Result<(), Fault> {
        self.note("reset");
        Ok(())
    }
    fn renew(&self) -> Result<(), Fault> {
        Ok(())
    }
}

impl Vitals for Yard {
    type Host = Bench;
    type Database = Self;

    fn host(&self) -> &Bench {
        &self.0.bench
    }
    fn database(&self) -> Self {
        self.clone()
    }
    fn server(&self) -> ServerId {
        OWN
    }
    fn calling(&self) -> Calling {
        self.0.calling
    }
    fn address(&self) -> String {
        "home".to_owned()
    }
    fn zone(&self) -> Option<Bytes> {
        Some(Bytes::from_static(b"zone"))
    }
    fn sheltered_zone(&self) -> Option<Bytes> {
        let sheltered = self.0.sheltered.borrow();
        sheltered.map(|zone| Bytes::from_static(zone.as_bytes()))
    }
    fn shelter_changed(&self) -> Operation<()> {
        self.on(Signal::ShelterChanged)
    }
    fn is_shelter_settled(&self) -> Answer {
        Answer::Yes
    }
    fn end_shelter(&self) {
        self.note("end shelter");
    }
    fn forget_shelter(&self) {
        *self.0.sheltered.borrow_mut() = None;
    }
    fn recorded(&self) -> Recorded {
        self.0.recorded.get()
    }
    fn record(&self, health: Health) {
        self.note(format!("record {}", health.label()));
        self.0.recorded.set(match health.is_unhealthy() {
            Answer::Yes => Recorded::Unhealthy,
            Answer::No => Recorded::Healthy,
        });
    }
    fn count_unhealthy(&self, change: Change) {
        self.note(format!("unhealthy {}", change as i32));
    }
    fn recruit_again(&self) {
        self.note("recruit");
    }
    fn want_teams(&self) {
        self.note("want teams");
    }
    fn revived(&self) -> Operation<()> {
        self.on(Signal::Shifted)
    }
    fn lost(&self) -> Operation<()> {
        self.on(Signal::Shifted)
    }
    fn is_available(&self) -> Answer {
        Answer::Yes
    }
    fn vacancy(&self) -> Vacancy {
        Vacancy {
            fresh_versions: FRESH,
            recheck_delay: 0.5,
        }
    }
    fn is_vacant(&self, _transaction: &Self) -> Operation<Answer> {
        self.note("vacant");
        ready(Ok(Answer::Yes)).boxed_local()
    }
    fn shards(&self) -> i32 {
        0
    }
}

impl Clerk for Yard {
    type Host = Bench;
    type Database = Self;

    fn host(&self) -> &Bench {
        &self.0.bench
    }
    fn database(&self) -> Self {
        self.clone()
    }
    fn server(&self) -> ServerId {
        OWN
    }
    fn calling(&self) -> Calling {
        self.0.calling
    }
    fn identify(&self) -> Operation<()> {
        self.done("identify")
    }
    fn is_unsupported(&self) -> Answer {
        self.0.unsupported
    }
    fn draft(&self) {
        self.note("draft");
    }
    fn entries(&self) -> Entries {
        Entries {
            listing: b"listing".to_vec(),
            metadata: b"metadata".to_vec(),
        }
    }
    fn keep_age(&self, stored: &[u8]) -> Result<(), Fault> {
        self.note(format!("age {}", stored.escape_ascii()));
        Ok(())
    }
    fn drafted(&self) -> Vec<u8> {
        b"draft".to_vec()
    }
    fn token(&self) -> String {
        "token".to_owned()
    }
    fn is_wanted(&self) -> Answer {
        self.0.wanted
    }
    fn is_retiring(&self) -> Answer {
        Answer::No
    }
    fn retire(&self) {
        self.note("retire");
    }
    fn enqueue(&self) {
        self.note("enqueue");
    }
}

impl Depot for Yard {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.0.bench
    }
    fn first_delay(&self) -> f64 {
        60.0
    }
    fn servers(&self) -> usize {
        3
    }
    fn calm(&self) -> Operation<()> {
        self.done("calm")
    }
    fn migration(&self) -> Migration {
        self.0.migration
    }
    fn configured(&self) -> String {
        "memory".to_owned()
    }
    fn outdated(&self) -> Vec<Outdated> {
        self.0.outdated.borrow_mut().pop_front().unwrap_or_default()
    }
    fn condemn(&self, server: ServerId) {
        self.note(format!("condemn {}", server.low));
    }
}

impl Ward for Yard {
    type Host = Bench;
    type Vitals = Self;
    type Clerk = Self;

    fn host(&self) -> &Bench {
        &self.0.bench
    }
    fn vitals(&self) -> Self {
        self.clone()
    }
    fn clerk(&self) -> Self {
        self.clone()
    }
    fn server(&self) -> ServerId {
        OWN
    }
    fn calling(&self) -> Calling {
        self.0.calling
    }
    fn primary(&self) -> Answer {
        Answer::Yes
    }
    fn measured(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn desired_teams(&self) -> usize {
        3
    }
    fn is_lagging(&self) -> Answer {
        Answer::No
    }
    fn is_local(&self) -> Answer {
        Answer::Yes
    }
    fn is_well_placed(&self) -> Answer {
        Answer::Yes
    }
    fn is_store_due(&self) -> Answer {
        Answer::No
    }
    fn address(&self) -> String {
        "home".to_owned()
    }
    fn process(&self) -> String {
        "process".to_owned()
    }
    fn shards(&self) -> usize {
        10
    }
    fn neighbours(&self) -> Vec<Neighbour> {
        self.0.neighbours.clone()
    }
    fn rouse(&self, servers: &[ServerId]) {
        servers
            .iter()
            .for_each(|server| self.note(format!("rouse {}", server.low)));
    }
    fn aptitude(&self) -> Aptitude {
        Aptitude {
            fitness: 1,
            optimal_teams: 1,
            unfit: Answer::No,
        }
    }
    fn listings(&self) -> Vec<Listing> {
        self.0.listings.clone()
    }
    fn wiggling(&self) -> Option<ServerId> {
        self.0.wiggling
    }
    fn expect_nothing(&self) {
        self.note("expect nothing");
    }
    fn expect_neighbour(&self, server: ServerId) {
        self.note(format!("expect {}", server.low));
    }
    fn expect_optimal_teams(&self) {
        self.note("expect teams");
    }
    fn expect_listings(&self) {
        self.note("expect listings");
    }
    fn expected(&self) -> Operation<()> {
        self.on(Signal::SurroundingsChanged)
    }
    fn is_enabled(&self) -> Answer {
        match self
            .0
            .refusals
            .replace(self.0.refusals.get().saturating_sub(1))
        {
            0 => Answer::Yes,
            _ => Answer::No,
        }
    }
    fn expel(&self) {
        self.note("expel");
    }
    fn recruit_again(&self) {
        self.note("recruit");
    }
    fn want_teams(&self) {
        self.note("want teams");
    }
    fn build_again(&self) {
        self.note("build");
    }
    fn prospects(&self) -> Prospects {
        Prospects {
            teams: 0,
            last_build_failed: Answer::No,
        }
    }
    fn released(&self) -> Operation<()> {
        self.on(Signal::Released)
    }
    fn finish_update(&self) {
        self.note("updated");
    }
    fn remove(&self) -> Operation<()> {
        self.done("remove")
    }
    fn depart(&self) {
        self.note("depart");
    }
    fn moved(&self) -> Operation<()> {
        self.on(Signal::Moved)
    }
    fn arrival(&self) -> Arrival {
        self.0.arrival
    }
    fn adopt(&self) {
        self.note("adopt");
    }
    fn residents(&self) -> usize {
        self.0.residents
    }
    fn raze_machine(&self) {
        self.note("raze");
    }
    fn leave_machine(&self) {
        self.note("leave");
    }
    fn find_machine(&self) {
        self.note("find");
    }
    fn rehouse(&self, _zone_changed: Answer) -> Answer {
        self.note("rehouse");
        self.0.replaced
    }
    fn is_discarding(&self) -> Answer {
        Answer::No
    }
    fn discard(&self) {
        self.note("discard");
    }
    fn follow_moves(&self) {
        self.note("follow");
    }
    fn store_condemned(&self) -> Operation<()> {
        self.on(Signal::StoreCondemned)
    }
    fn stores(&self) -> Stores {
        Stores {
            held: "ssd".to_owned(),
            configured: "memory".to_owned(),
        }
    }
    fn roused(&self) -> Operation<()> {
        self.on(Signal::Roused)
    }
    fn rest(&self) {
        self.note("rest");
    }
    fn lag_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn lag_policy_changed(&self) -> Operation<()> {
        pending().boxed_local()
    }
    fn queue_changed(&self) -> Operation<()> {
        self.on(Signal::QueueChanged)
    }
    fn queue(&self) -> i64 {
        self.0.queue
    }
    fn queue_threshold(&self) -> i64 {
        5
    }
    fn rebalance(&self) {
        self.note("rebalance");
    }
    fn trace_teams(&self) {
        self.note("trace teams");
    }
    fn hears_faults(&self) -> Answer {
        Answer::Yes
    }
    fn complain(&self, fault: Fault) {
        self.note(format!("complain {}", fault.code.0));
    }
}

fn poll<T>(work: impl Future<Output = Result<T, Fault>>) -> Poll<Result<T, Fault>> {
    pin!(work).poll(&mut Context::from_waker(Waker::noop()))
}

fn sound() -> Rc<Cell<Health>> {
    Rc::new(Cell::new(Health::SOUND))
}

#[test]
fn a_lost_server_is_watched_until_it_is_empty() {
    let yard = Yard::signalled(&[Signal::Shifted], Field::default());
    let health = sound();
    let outcome = poll(monitor(yard.clone(), health.clone(), Version(0)));
    assert_eq!(outcome, Poll::Ready(Ok(())));
    assert_eq!(health.get().label(), "Failed");
    assert_eq!(
        *yard.0.log.borrow(),
        [
            "record Healthy",
            "unhealthy 1",
            "record Failed",
            "recruit",
            "reset",
            "reset",
            "vacant",
        ]
    );
    assert_eq!(*yard.0.bench.pauses.borrow(), [0.5, 0.5]);
}

#[test]
fn a_revived_server_wants_teams() {
    let yard = Yard::signalled(&[Signal::Shifted], Field::default());
    let health = Rc::new(Cell::new(Health {
        failed: Answer::Yes,
        ..Health::SOUND
    }));
    yard.0.version.set(STUCK);
    yard.0.recorded.set(Recorded::Unhealthy);
    assert!(poll(monitor(yard.clone(), health.clone(), Version(0))).is_pending());
    assert_eq!(health.get(), Health::SOUND);
    assert_eq!(yard.did("want teams"), 1);
    assert_eq!(yard.did("unhealthy -1"), 1);
    assert_eq!(yard.told("StorageServerBecomeHealthy"), 1);
}

#[test]
fn shelter_hides_failures() {
    let within = |zone, signals: &[Signal]| {
        let yard = Yard::signalled(
            signals,
            Field {
                sheltered: RefCell::new(Some(zone)),
                ..Field::default()
            },
        );
        let health = Rc::new(Cell::new(Health {
            failed: Answer::Yes,
            ..Health::SOUND
        }));
        assert!(poll(monitor(yard.clone(), health.clone(), Version(0))).is_pending());
        (yard, health.get().failed)
    };
    let (own, failed) = within("zone", &[]);
    assert_eq!((failed, own.told("SSFailureTracker")), (Answer::No, 0));
    let (every, failed) = within("IgnoreSSFailures", &[]);
    assert_eq!((failed, every.told("SSFailureTracker")), (Answer::No, 1));
}

#[test]
fn a_failure_elsewhere_ends_the_shelter() {
    let yard = Yard::signalled(
        &[Signal::Shifted],
        Field {
            sheltered: RefCell::new(Some("elsewhere")),
            ..Field::default()
        },
    );
    assert!(poll(monitor(yard.clone(), sound(), Version(0))).is_ready());
    assert_eq!(yard.did("end shelter"), 1);
    assert_eq!(*yard.0.sheltered.borrow(), None);
    assert_eq!(yard.told("MaintenanceZoneCleared"), 1);
}

#[test]
fn a_twin_is_not_counted() {
    let yard = Yard::signalled(
        &[Signal::Shifted],
        Field {
            calling: Calling::Twin,
            ..Field::default()
        },
    );
    assert!(poll(monitor(yard.clone(), sound(), Version(0))).is_ready());
    assert_eq!(yard.did("unhealthy 1"), 0);
}

#[test]
fn a_listed_server_is_recorded() {
    let yard = Yard::of(Field {
        wanted: Answer::No,
        ..Field::default()
    });
    assert!(poll(keep_record(yard.clone())).is_pending());
    assert_eq!(
        *yard.0.log.borrow(),
        [
            "identify",
            "draft",
            "age metadata",
            "set metadata draft",
            "set \\xff\\x02/serverMetadataChanges token",
            "commit",
            "retire",
            "enqueue",
        ]
    );
}

#[test]
fn a_recorded_server_leaves_its_transaction_behind() {
    [Answer::Yes, Answer::No].into_iter().for_each(|listed| {
        let yard = Yard::of(Field {
            listed,
            ..Field::default()
        });
        let mut waiting = pin!(keep_record(yard.clone()));
        let mut context = Context::from_waker(Waker::noop());
        assert!(waiting.as_mut().poll(&mut context).is_pending());
        assert_eq!(Rc::strong_count(&yard.0), 1);
    });
}

#[test]
fn an_unlisted_server_is_left_alone() {
    let yard = Yard::of(Field {
        listed: Answer::No,
        ..Field::default()
    });
    assert!(poll(keep_record(yard.clone())).is_pending());
    assert_eq!(*yard.0.log.borrow(), ["identify", "draft"]);
    assert_eq!(yard.told("UpdateStorageMetadataNoOp"), 1);
}

#[test]
fn an_unsupported_store_is_an_error() {
    let yard = Yard::of(Field {
        unsupported: Answer::Yes,
        ..Field::default()
    });
    assert_eq!(poll(keep_record(yard)), Poll::Ready(Err(Fault::INTERNAL)));
}

#[test]
fn outdated_stores_are_condemned_only_when_migration_is_aggressive() {
    let outdated = |server| Outdated {
        server,
        store: "ssd".to_owned(),
    };
    let clear = |migration| {
        let yard = Yard::of(Field {
            migration,
            outdated: RefCell::new([vec![outdated(OWN), outdated(OTHER)]].into()),
            ..Field::default()
        });
        assert_eq!(poll(clear_outdated(yard.clone())), Poll::Ready(Ok(())));
        assert_eq!(yard.told("WrongStoreTypeRemover"), 2);
        yard
    };
    let aggressive = clear(Migration::Aggressive);
    assert_eq!(
        *aggressive.0.log.borrow(),
        ["calm", "condemn 1", "condemn 2", "calm"]
    );
    assert_eq!(*clear(Migration::Gradual).0.log.borrow(), ["calm"]);
}

#[test]
fn neighbours_yield_to_the_fuller_server() {
    let neighbour = |server, shards, failed| Neighbour {
        server,
        shards,
        failed,
        undesired: Answer::No,
    };
    let yard = Yard::of(Field {
        neighbours: vec![
            neighbour(OTHER, 4, Answer::No),
            neighbour(THIRD, 40, Answer::Yes),
        ],
        ..Field::default()
    });
    assert!(poll(guard(yard.clone(), Version(0))).is_pending());
    assert_eq!((yard.did("expect 2"), yard.did("expect 3")), (1, 1));
    assert_eq!((yard.did("rouse 2"), yard.did("rouse 3")), (1, 0));
    assert_eq!(yard.did("record Healthy"), 1);
    let outranked = Yard::of(Field {
        neighbours: vec![neighbour(OTHER, 10, Answer::No)],
        version: Cell::new(STUCK),
        ..Field::default()
    });
    assert!(poll(guard(outranked.clone(), Version(0))).is_pending());
    assert_eq!(outranked.did("record Undesired"), 1);
}

#[test]
fn a_wiggle_of_another_server_is_ignored() {
    let banned = |ban, wiggling| {
        let yard = Yard::of(Field {
            listings: vec![Listing {
                ban,
                address: "home".to_owned(),
            }],
            wiggling,
            version: Cell::new(STUCK),
            ..Field::default()
        });
        yard.0.signals.borrow_mut().push_back(Signal::Released);
        assert_eq!(poll(guard(yard.clone(), Version(0))), Poll::Ready(Ok(())));
        yard
    };
    let stale = banned(Ban::Wiggling, Some(OTHER));
    assert_eq!(stale.told("InvalidWiggleServer"), 1);
    assert_eq!(stale.told("PerpetualStorageWiggleSS"), 0);
    let own = banned(Ban::Wiggling, Some(OWN));
    assert_eq!(own.told("InvalidWiggleServer"), 0);
    assert_eq!(own.told("PerpetualStorageWiggleSS"), 1);
}

#[test]
fn a_failed_server_is_expelled_once_distribution_is_enabled() {
    let yard = Yard::of(Field {
        listings: vec![Listing {
            ban: Ban::Failed,
            address: "home".to_owned(),
        }],
        refusals: Cell::new(2),
        ..Field::default()
    });
    let conflict = Fault::genuine(ErrorCode::MOVE_KEYS_CONFLICT);
    assert_eq!(
        poll(guard(yard.clone(), Version(0))),
        Poll::Ready(Err(conflict))
    );
    assert_eq!(*yard.0.bench.pauses.borrow(), [0.0, 1.0, 1.0, 0.0]);
    assert_eq!((yard.did("expel"), yard.did("complain 1010")), (1, 1));
    assert_eq!(
        yard.fault_of("StorageServerTrackerCancelled"),
        Some(conflict)
    );
}

#[test]
fn a_released_server_is_removed() {
    let yard = Yard::signalled(&[Signal::Released], Field::default());
    assert_eq!(poll(guard(yard.clone(), Version(0))), Poll::Ready(Ok(())));
    let log = yard.0.log.borrow();
    assert_eq!(log[log.len() - 3..], ["updated", "remove", "depart"]);
    assert_eq!(yard.told("StatusMapChange"), 2);
    assert_eq!(yard.told("StorageServerTrackerCancelled"), 0);
}

#[test]
fn a_moved_server_changes_its_machine_and_teams() {
    let moved = |residents, replaced| {
        let yard = Yard::signalled(
            &[Signal::Moved],
            Field {
                residents,
                replaced,
                ..Field::default()
            },
        );
        assert!(poll(guard(yard.clone(), Version(0))).is_pending());
        let log = yard.0.log.borrow();
        let start = log.iter().position(|act| act == "adopt").expect("it moves");
        let end = log
            .iter()
            .position(|act| act == "trace teams")
            .expect("it ends");
        let own = |act: &&String| !["identify", "draft", "age metadata"].contains(&act.as_str());
        log[start..end]
            .iter()
            .filter(own)
            .filter(|act| !act.starts_with("set") && *act != "commit" && *act != "enqueue")
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(
        moved(1, Answer::Yes),
        [
            "adopt",
            "raze",
            "find",
            "rehouse",
            "want teams",
            "discard",
            "want teams",
            "follow",
            "build",
            "recruit",
        ]
    );
    assert_eq!(
        moved(2, Answer::No),
        [
            "adopt",
            "leave",
            "find",
            "rehouse",
            "want teams",
            "follow",
            "build",
            "recruit",
        ]
    );
}

#[test]
fn every_other_signal_is_answered() {
    let yard = Yard::signalled(
        &[
            Signal::SurroundingsChanged,
            Signal::StoreCondemned,
            Signal::Roused,
            Signal::QueueChanged,
        ],
        Field::default(),
    );
    assert!(poll(guard(yard.clone(), Version(0))).is_pending());
    assert_eq!(yard.told("SameAddressChangedStatus"), 1);
    assert_eq!(yard.told("UndesiredStorageServerTriggered"), 1);
    assert_eq!((yard.did("rest"), yard.did("rebalance")), (1, 1));
    assert_eq!(yard.did("expect nothing"), 5);
}

#[test]
fn an_abandoned_guard_says_so() {
    let yard = Yard::of(Field::default());
    assert!(poll(guard(yard.clone(), Version(0))).is_pending());
    assert_eq!(
        yard.fault_of("StorageServerTrackerCancelled"),
        Some(Fault::CANCELLED)
    );
    assert_eq!(yard.did("complain 1101"), 0);
}
