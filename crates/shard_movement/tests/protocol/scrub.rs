use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use crustacean_core::{error::ErrorCode, key::KeyRange};
use crustacean_runtime::{
    fault::Fault,
    host::{Host, Hosted, Operation},
};
use crustacean_shard_movement::{
    database::Direction,
    identity::Id,
    jobs::Job,
    keyspace::{AUDIT_RANGES, AUDIT_SERVERS, AUDITS, SERVER_LIST, owned_by},
    lease::Lease,
    mover::Mover,
    partition::covers,
    queue::whole,
    reasons::{
        AUDIT_CANCELLED, AUDIT_FAILED, AUDIT_LIMIT_EXCEEDED, AUDIT_MISMATCH, AUDIT_NOT_RECORDED,
        AUDIT_OUTDATED, MOVE_KEYS_CONFLICT, NOT_IMPLEMENTED, TIMED_OUT,
    },
    scrub::{
        archive::Listing,
        comparison::{Mismatch, coalesced},
        desk::{Desk, Opening, Order},
        office::{Coverage, Exam, Examinee, Office, Place, Role, ScrubRules, archive},
        record::{Engine, Kind, Phase, Record},
        registry::Registry,
        stored::Stored,
        subject::Sphere,
    },
    tuning::Switch,
};
use crustacean_wire::greeting::ProtocolVersion;
use futures::FutureExt;

use crate::{
    clock::Clock,
    registry::{FakeMover, cell},
    trial::{CELLS, Trial, finish, server},
};

const MEMBERS: u64 = 5;
const REMOVED: u64 = 6;
const TWIN: u64 = 7;
const STRANGER: u64 = 50;
const KEPT: i32 = 3;
const LONGEST_COMMIT: f64 = 0.1;
const WANTED: Engine = Engine(2);
const OTHER: Engine = Engine(1);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Flaw {
    Absent,
    At(usize),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Ruin {
    Absent,
    Total,
}

type Answers = Rc<RefCell<Vec<Result<Id, Fault>>>>;

struct Bureau {
    mover: FakeMover,
    clock: Clock,
    lease: Lease,
    rules: ScrubRules,
    flaw: Flaw,
    ruin: Ruin,
    examining: Cell<i32>,
    examined: Cell<u64>,
}

#[derive(Clone)]
struct FakeOffice(Rc<Bureau>);

#[derive(Clone, Debug)]
struct FakeServer(u64);

struct Examining(FakeOffice);

impl Examining {
    fn enter(office: &FakeOffice) -> Self {
        let Bureau {
            examining, rules, ..
        } = office.0.as_ref();
        examining.set(examining.get() + 1);
        assert!(examining.get() <= rules.tasks, "the budget bounds the work");
        Self(office.clone())
    }
}

impl Drop for Examining {
    fn drop(&mut self) {
        let examining = &self.0.0.examining;
        examining.set(examining.get() - 1);
    }
}

impl Examinee for FakeServer {
    fn id(&self) -> Id {
        server(self.0)
    }

    fn role(&self) -> Role {
        match self.0 {
            TWIN => Role::Twin,
            _ => Role::Storage,
        }
    }
}

impl FakeOffice {
    fn new(trial: &Trial, flaw: Flaw, ruin: Ruin) -> Self {
        match flaw {
            Flaw::Absent => {}
            Flaw::At(place) => trial.mover.tamper(place, server(STRANGER)),
        }
        Self(Rc::new(Bureau {
            mover: trial.mover.clone(),
            clock: trial.clock.clone(),
            lease: trial.lease,
            rules: ScrubRules {
                tasks: 1 + trial.dice.below(4) as i32,
                retries: match ruin {
                    Ruin::Absent => 1000,
                    Ruin::Total => 4,
                },
                bytes_per_second: 1000,
                verbose: Switch::On,
                kept: KEPT,
                region_rows: 2 + trial.dice.below(5) as i32,
                region_bytes: 10_000,
                release: ProtocolVersion::PLAIN.0,
            },
            flaw,
            ruin,
            examining: Cell::new(0),
            examined: Cell::new(0),
        }))
    }

    fn records(&self) -> Vec<Stored> {
        let rows = self.0.mover.rows_under(AUDITS);
        rows.iter()
            .map(|row| Stored::decoded(&row.value).expect("the record is readable"))
            .collect()
    }

    fn record(&self, id: Id) -> Record {
        let records = self.records();
        let found = records.iter().find(|stored| stored.id() == id);
        Record::try_from(found.expect("the audit is recorded")).expect("its kind is known")
    }

    fn phase(&self, id: Id) -> Phase {
        self.record(id).phase
    }

    fn spoils(&self, keys: &KeyRange) -> bool {
        match self.0.flaw {
            Flaw::Absent => false,
            Flaw::At(place) => keys.contains(&cell(place)),
        }
    }

    fn answer<T: Clone + 'static>(&self, value: T) -> Operation<T> {
        let clock = &self.0.clock;
        match clock.storms(40) {
            true => clock.after(0.1, || Err(Fault::genuine(TIMED_OUT))),
            false => clock.soon(value),
        }
    }

    fn check_covered(&self, record: &Record, sphere: Sphere, keys: &KeyRange) {
        let map = record.subject().progress(sphere);
        let progress = self.0.mover.erased_progress(&map, keys);
        assert!(!progress.is_empty(), "the audit covers some cells");
        progress.iter().for_each(|value| {
            let noted = Stored::decoded(value).expect("every cell was examined");
            assert_eq!((noted.id(), noted.phase()), (record.id, Phase::Complete));
        });
        assert_eq!(self.0.mover.rows_under(AUDIT_RANGES), []);
        assert_eq!(self.0.mover.rows_under(AUDIT_SERVERS), []);
    }
}

impl Hosted for FakeOffice {
    type Host = Clock;

    fn host(&self) -> &Clock {
        &self.0.clock
    }
}

impl Office for FakeOffice {
    type Database = FakeMover;
    type Server = FakeServer;

    fn id(&self) -> Id {
        Id([99, 1])
    }

    fn lease(&self) -> Lease {
        self.0.lease
    }

    fn rules(&self) -> &ScrubRules {
        &self.0.rules
    }

    fn database(&self) -> &FakeMover {
        &self.0.mover
    }

    fn is_enabled(&self) -> bool {
        self.0.mover.is_enabled()
    }

    fn employ(&self, work: Operation<()>) {
        self.spawn(work.map(drop).boxed_local());
    }
    fn random_id(&self) -> Id {
        self.0.mover.random_id()
    }

    fn servers(&self) -> Operation<Vec<FakeServer>> {
        let listed = self.0.mover.rows_under(SERVER_LIST);
        let is_listed = |id: Id| {
            let key = owned_by(SERVER_LIST, id);
            id != server(REMOVED) || listed.iter().any(|row| row.key == key)
        };
        let servers = (1..=TWIN).filter(|number| is_listed(server(*number)));
        self.answer(servers.map(FakeServer).collect())
    }

    fn places(&self, keys: &KeyRange) -> Operation<Vec<Place<FakeServer>>> {
        let places = (0..CELLS)
            .map(|place| match place + 1 {
                CELLS => whole().since(&cell(place)),
                next => whole().since(&cell(place)).until(&cell(next)),
            })
            .enumerate()
            .filter(|(_, held)| held.begin() < keys.end() && keys.begin() < held.end())
            .take(4)
            .map(|(place, held)| {
                let member = |step: usize| FakeServer((place + step) as u64 % MEMBERS + 1);
                Place {
                    keys: held
                        .since(keys.begin().max(held.begin()))
                        .until(keys.end().min(held.end())),
                    groups: vec![vec![member(0), member(1)], vec![member(2)]],
                }
            });
        self.answer(places.collect())
    }

    fn engine(&self, server: &FakeServer) -> Operation<Result<Engine, Fault>> {
        self.0.clock.soon(match server.0 {
            1 => Err(Fault::genuine(TIMED_OUT)),
            2 => Ok(WANTED),
            _ => Ok(OTHER),
        })
    }

    fn examine(&self, server: &FakeServer, exam: &Exam) -> Operation<()> {
        assert!(!exam.targets.contains(&server.id()));
        assert!(covers(&whole(), &exam.keys), "the audit stays in range");
        let sphere = match exam.kind {
            Kind::Servers => Sphere::On(server.id()),
            _ => Sphere::Everywhere,
        };
        let (office, exam) = (self.clone(), exam.clone());
        let examining = Examining::enter(self);
        self.0.examined.set(self.0.examined.get() + 1);
        if server.0 == REMOVED {
            self.0.mover.erase(owned_by(SERVER_LIST, server.id()));
        }
        let clock = &self.0.clock;
        let ruined = self.0.ruin == Ruin::Total || server.0 == REMOVED;
        let lost = ruined || clock.storms(6);
        let after = clock.uniform() * 3.0;
        let answer = clock.after(after, move || match lost {
            true => Err(Fault::genuine(TIMED_OUT)),
            false => Ok(()),
        });
        async move {
            let _examining = examining;
            answer.await?;
            let (phase, verdict) = match office.spoils(&exam.keys) {
                true => (Phase::Mismatched, Err(Fault::genuine(AUDIT_MISMATCH))),
                false => (Phase::Complete, Ok(())),
            };
            let progress = Stored::from(&Record {
                id: exam.audit,
                owner: exam.owner,
                keys: exam.keys,
                kind: exam.kind,
                engine: Engine::ANY,
                phase,
            });
            archive(&office).note(&progress, sphere).await?;
            verdict
        }
        .boxed_local()
    }
}

fn order(trial: &Trial, kind: Kind) -> Order {
    Order {
        kind,
        keys: trial.keys(),
        engine: match kind {
            Kind::Regions | Kind::Replicas => [Engine::ANY, WANTED][trial.dice.below(2) as usize],
            Kind::Locations | Kind::Servers => Engine::ANY,
        },
    }
}

fn asked(
    clock: &Clock,
    desk: &Desk<FakeOffice>,
    order: &Order,
) -> Result<Result<Id, Fault>, Fault> {
    let answers = Answers::default();
    let place = answers.clone();
    let answer = Box::new(move |answer| place.borrow_mut().push(answer));
    let job = Job::start(desk.clone().request(order.clone(), answer));
    finish(clock, &job)?;
    let answered = answers.borrow().first().copied();
    Ok(answered.expect("a request that ends is answered"))
}

fn opened(clock: &Clock, office: &FakeOffice) -> Desk<FakeOffice> {
    let desk = Desk::new(office.clone());
    assert_eq!(desk.open(), Opening::Closed);
    assert_eq!(desk.open(), Opening::Opened);
    finish(clock, &Job::start(desk.clone().resume())).expect("the audits resume");
    desk
}

fn launched(clock: &Clock, office: &FakeOffice, order: &Order) -> (Desk<FakeOffice>, Id) {
    let desk = opened(clock, office);
    match asked(clock, &desk, order) {
        Ok(answer) => (desk, answer.expect("an audit starts")),
        Err(fault) => {
            assert_eq!(fault.code, AUDIT_FAILED);
            (opened(clock, office), Id([1, 0]))
        }
    }
}

fn check_audit(seed: u64, kind: Kind, flaw: Flaw) {
    let trial = Trial::begin(seed);
    let office = FakeOffice::new(&trial, flaw, Ruin::Absent);
    let order = order(&trial, kind);
    let (_desk, id) = launched(&trial.clock, &office, &order);
    trial.clock.run_for(4000.0);
    let record = office.record(id);
    let relevant = match (kind, order.engine, flaw) {
        (_, _, Flaw::Absent) => false,
        (Kind::Locations | Kind::Servers, _, _) => true,
        (_, Engine::ANY, _) => office.spoils(&order.keys),
        (_, _, Flaw::At(place)) => {
            let members = [0, 1, 2].map(|step| (place as u64 + step) % MEMBERS + 1);
            assert!(kind != Kind::Replicas || record.phase != Phase::Running);
            match kind {
                Kind::Replicas => office.spoils(&order.keys) && members.contains(&2),
                _ => record.phase == Phase::Mismatched,
            }
        }
    };
    let expected = match relevant {
        true => Phase::Mismatched,
        false => Phase::Complete,
    };
    assert_eq!(record.phase, expected, "{kind:?} with seed {seed}");
    let whole = whole();
    match (expected, kind) {
        (Phase::Complete, Kind::Servers) => (1..=MEMBERS)
            .for_each(|number| office.check_covered(&record, Sphere::On(server(number)), &whole)),
        (Phase::Complete, Kind::Locations) => {
            office.check_covered(&record, Sphere::Everywhere, &whole)
        }
        (Phase::Complete, _) => office.check_covered(&record, Sphere::Everywhere, &order.keys),
        _ => {}
    }
    assert_eq!(office.0.examining.get(), 0);
    if flaw == Flaw::Absent {
        assert_eq!(trial.clock.faults(), Vec::<String>::new());
    }
}

#[test]
fn a_sound_audit_examines_every_key_and_completes() {
    (0..200).for_each(|seed| {
        Kind::ALL
            .into_iter()
            .for_each(|kind| check_audit(seed, kind, Flaw::Absent));
    });
}

#[test]
fn a_flaw_ends_an_audit_with_a_mismatch() {
    (0..200).for_each(|seed| {
        let flaw = Flaw::At(seed as usize % CELLS);
        Kind::ALL
            .into_iter()
            .for_each(|kind| check_audit(seed, kind, flaw));
    });
}

#[test]
fn an_audit_that_never_succeeds_ends_as_failed() {
    (0..20).for_each(|seed| {
        [Kind::Regions, Kind::Replicas, Kind::Servers]
            .into_iter()
            .for_each(|kind| {
                let trial = Trial::begin(seed);
                trial.clock.calm();
                let office = FakeOffice::new(&trial, Flaw::Absent, Ruin::Total);
                let order = Order {
                    engine: Engine::ANY,
                    ..order(&trial, kind)
                };
                let (_desk, id) = launched(&trial.clock, &office, &order);
                trial.clock.run_for(4000.0);
                assert_eq!(office.phase(id), Phase::Failed);
                assert_eq!(office.0.examining.get(), 0);
            });
    });
}

#[test]
fn a_running_audit_is_shared_and_blocks_wider_ones() {
    (0..200).for_each(|seed| {
        let trial = Trial::begin(seed);
        trial.clock.calm();
        let office = FakeOffice::new(&trial, Flaw::Absent, Ruin::Absent);
        let narrow = Order {
            kind: Kind::Replicas,
            keys: whole().since(&cell(2)).until(&cell(9)),
            engine: Engine::ANY,
        };
        let (desk, id) = launched(&trial.clock, &office, &narrow);
        if office.phase(id) == Phase::Running {
            let inner = Order {
                keys: narrow.keys.since(&cell(4)),
                ..narrow.clone()
            };
            assert!(covers(&narrow.keys, &inner.keys));
            let wide = Order {
                keys: whole(),
                ..narrow.clone()
            };
            let answers: Vec<Result<Id, Fault>> = [&inner, &wide]
                .map(|order| {
                    let answers = Answers::default();
                    let place = answers.clone();
                    let answer = Box::new(move |answer| place.borrow_mut().push(answer));
                    let job = Job::start(desk.clone().request(order.clone(), answer));
                    let answered = answers.borrow().first().copied();
                    assert!(!job.is_running());
                    answered.expect("a running audit answers at once")
                })
                .to_vec();
            let refusal = Err(Fault::genuine(AUDIT_LIMIT_EXCEEDED));
            assert_eq!(answers, [Ok(id), refusal]);
        }
        trial.clock.run_for(4000.0);
        assert_eq!(office.phase(id), Phase::Complete);
        let nothing = Order {
            keys: narrow.keys.since(narrow.keys.end()),
            ..narrow
        };
        let refusal = asked(&trial.clock, &desk, &nothing).expect("the desk stays open");
        assert_eq!(refusal, Err(Fault::genuine(AUDIT_FAILED)));
    });
}

#[test]
fn a_cancelled_audit_stops_asking() {
    (0..200).for_each(|seed| {
        Kind::ALL.into_iter().for_each(|kind| {
            let trial = Trial::begin(seed);
            trial.clock.calm();
            let office = FakeOffice::new(&trial, Flaw::Absent, Ruin::Absent);
            let (desk, id) = launched(&trial.clock, &office, &order(&trial, kind));
            let cancel = |id| {
                let answers = Answers::default();
                let place = answers.clone();
                let answer = Box::new(move |answer| place.borrow_mut().push(answer));
                let job = Job::start(desk.clone().cancel(kind, id, answer));
                finish(&trial.clock, &job).expect("a cancellation is answered");
                let answered = answers.borrow().first().copied();
                answered.expect("a cancellation is answered")
            };
            assert_eq!(cancel(id), Ok(id));
            assert_eq!(office.0.examining.get(), 0);
            let examined = office.0.examined.get();
            trial.clock.run_for(1000.0);
            assert_eq!(office.0.examined.get(), examined);
            assert_eq!(office.phase(id), Phase::Failed);
            assert_eq!(office.0.mover.rows_under(AUDIT_RANGES), []);
            assert_eq!(office.0.mover.rows_under(AUDIT_SERVERS), []);
            assert_eq!(cancel(id), Ok(id));
        });
    });
}

#[test]
fn a_dismissed_desk_stops_asking_and_its_successor_finishes() {
    (0..200).for_each(|seed| {
        Kind::ALL.into_iter().for_each(|kind| {
            let trial = Trial::begin(seed);
            trial.clock.calm();
            let office = FakeOffice::new(&trial, Flaw::Absent, Ruin::Absent);
            let (desk, id) = launched(&trial.clock, &office, &order(&trial, kind));
            desk.dismiss();
            assert_eq!(office.0.examining.get(), 0);
            let examined = office.0.examined.get();
            trial.clock.run_for(LONGEST_COMMIT);
            let phase = office.phase(id);
            trial.clock.run_for(1000.0);
            assert_eq!(office.0.examined.get(), examined);
            assert_eq!(office.phase(id), phase);
            let _successor = opened(&trial.clock, &office);
            trial.clock.run_for(1000.0);
            assert_eq!(office.phase(id), Phase::Complete);
        });
    });
}

#[test]
fn only_the_known_kinds_are_accepted() {
    let known: Vec<Result<Kind, ErrorCode>> = (0..6).map(Kind::try_from).collect();
    let refused = Err(NOT_IMPLEMENTED);
    let [regions, replicas, locations, servers] = Kind::ALL.map(Ok);
    assert_eq!(
        known,
        [refused, regions, replicas, locations, servers, refused]
    );
}

fn cells_of(ranges: &[KeyRange]) -> Vec<bool> {
    (0..CELLS)
        .map(|place| ranges.iter().any(|range| range.contains(&cell(place))))
        .collect()
}

#[test]
fn a_mismatch_is_found_exactly_when_the_keys_differ() {
    let trial = Trial::begin(3);
    let pieces = |count: u64| -> Vec<KeyRange> {
        let mut ranges: Vec<KeyRange> = (0..count).map(|_| trial.keys()).collect();
        ranges.sort_by(|left, right| left.begin().cmp(right.begin()));
        ranges.dedup_by(|next, last| next.begin() < last.end());
        ranges
    };
    let mut equal = 0;
    (0..20_000).for_each(|_| {
        let (left, right) = (pieces(1 + trial.dice.below(3)), pieces(trial.dice.below(4)));
        let same = cells_of(&left) == cells_of(&right);
        equal += u32::from(same);
        assert_eq!(Mismatch::find(&left, &right).is_none(), same);
        let merged = coalesced(left.iter().chain(&right).cloned().collect());
        assert!(
            merged
                .windows(2)
                .all(|pair| pair[0].end() < pair[1].begin())
        );
        let both: Vec<bool> = cells_of(&left)
            .into_iter()
            .zip(cells_of(&right))
            .map(|(left, right)| left || right)
            .collect();
        assert_eq!(cells_of(&merged), both);
    });
    assert!(equal > 50, "equal key sets were compared {equal} times");
}

fn draft(office: &FakeOffice, kind: Kind) -> Record {
    Record {
        id: Id::NONE,
        owner: office.id(),
        keys: whole(),
        kind,
        engine: Engine::ANY,
        phase: Phase::Running,
    }
}

fn worked<T: Clone + 'static>(
    office: &FakeOffice,
    work: impl AsyncFnOnce(&FakeOffice) -> Result<T, Fault> + 'static,
) -> Result<T, Fault> {
    let clerk = office.clone();
    let job = Job::start(async move { work(&clerk).await });
    finish(&office.0.clock, &job)
}

fn begun(office: &FakeOffice, kind: Kind) -> Id {
    let begun = worked(office, async move |office| {
        let draft = draft(office, kind);
        Registry::held(office, office.lease()).begin(&draft).await
    });
    begun.expect("the audit is recorded")
}

fn ended(office: &FakeOffice, id: Id, phase: Phase) {
    let record = Record {
        phase,
        ..office.record(id)
    };
    let saved = worked(office, async move |office| {
        let registry = Registry::held(office, office.lease());
        registry.save(&record, c"test").await
    });
    let repeated = Err(Fault::genuine(AUDIT_CANCELLED));
    assert!(saved == Ok(()) || (phase == Phase::Failed && saved == repeated));
    assert_eq!(office.phase(id), phase);
}

#[test]
fn audits_are_numbered_and_only_the_newest_ended_ones_are_kept() {
    (0..100).for_each(|seed| {
        let trial = Trial::begin(seed);
        let office = FakeOffice::new(&trial, Flaw::Absent, Ruin::Absent);
        let ends = [
            Phase::Failed,
            Phase::Complete,
            Phase::Running,
            Phase::Mismatched,
            Phase::Complete,
            Phase::Failed,
            Phase::Complete,
        ];
        let ids = ends.map(|end| {
            let id = begun(&office, Kind::Replicas);
            if end != Phase::Running {
                ended(&office, id, end);
            }
            id.first()
        });
        assert_eq!(ids, [1, 2, 3, 4, 5, 6, 7]);
        let resumed = worked(&office, async |office| {
            Registry::held(office, office.lease()).resume().await
        });
        let resumed: Vec<u64> = resumed
            .expect("the audits are read")
            .iter()
            .map(|record| record.id.first())
            .collect();
        assert_eq!(resumed, [3]);
        let kept: Vec<u64> = office
            .records()
            .iter()
            .map(|stored| stored.id().first())
            .collect();
        assert_eq!(kept, [3, 4, 5, 6, 7]);
        let latest = Id([6, 0]);
        let pruned = worked(&office, async move |office| {
            archive(office).prune(Kind::Replicas, latest, 1).await;
            Ok(())
        });
        assert_eq!(pruned, Ok(()));
        let listed = |listing| {
            let listed = worked(&office, async move |office| {
                archive(office).records(Kind::Replicas, listing).await
            });
            let listed = listed.expect("the audits are listed");
            listed
                .iter()
                .map(|stored| stored.id().first())
                .collect::<Vec<_>>()
        };
        assert_eq!(listed(Listing::EVERY), [3, 4, 6, 7]);
        let newest = Listing {
            direction: Direction::Backward,
            most: Some(2),
            phase: None,
        };
        assert_eq!(listed(newest), [7, 6]);
        let failed = Listing {
            most: None,
            phase: Some(Phase::Failed),
            ..newest
        };
        assert_eq!(listed(failed), [6]);
    });
}

#[test]
fn progress_is_refused_once_the_audit_has_changed_hands() {
    (0..100).for_each(|seed| {
        let trial = Trial::begin(seed);
        let office = FakeOffice::new(&trial, Flaw::Absent, Ruin::Absent);
        let id = begun(&office, Kind::Locations);
        let noted = |owner: Id, phase: Phase, keys: KeyRange| {
            let progress = Record {
                owner,
                phase,
                keys,
                ..office.record(id)
            };
            worked(&office, async move |office| {
                let progress = Stored::from(&progress);
                archive(office).note(&progress, Sphere::Everywhere).await
            })
        };
        let covered = || {
            let subject = office.record(id).subject();
            worked(&office, async move |office| {
                let archive = archive(office);
                archive
                    .coverage(subject, Sphere::Everywhere, &whole(), || {})
                    .await
            })
        };
        let owner = office.id();
        let (first, rest) = (whole().until(&cell(5)), whole().since(&cell(5)));
        assert_eq!(noted(owner, Phase::Complete, first), Ok(()));
        assert_eq!(covered(), Ok(Coverage::Partial));
        let outdated = noted(Id([3, 3]), Phase::Complete, rest.clone());
        assert_eq!(outdated, Err(Fault::genuine(AUDIT_OUTDATED)));
        assert_eq!(noted(owner, Phase::Mismatched, rest), Ok(()));
        assert_eq!(covered(), Ok(Coverage::Complete));
        ended(&office, id, Phase::Failed);
        let refused = Err(Fault::genuine(AUDIT_CANCELLED));
        assert_eq!(noted(owner, Phase::Complete, whole()), refused);
    });
}

#[test]
fn a_distributor_without_the_lease_records_nothing() {
    let trial = Trial::begin(5);
    let office = FakeOffice::new(&trial, Flaw::Absent, Ruin::Absent);
    let taken = finish(&trial.clock, &Job::start(Lease::take(trial.mover.clone())));
    assert!(taken.is_ok());
    let begun = worked(&office, async |office| {
        let draft = draft(office, Kind::Servers);
        Registry::held(office, office.lease()).begin(&draft).await
    });
    assert_eq!(begun, Err(Fault::genuine(AUDIT_NOT_RECORDED)));
    let resumed = worked(&office, async |office| {
        Registry::held(office, office.lease()).resume().await
    });
    assert_eq!(resumed, Err(Fault::genuine(MOVE_KEYS_CONFLICT)));
    assert_eq!(office.records(), []);
}
