mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
};

use bench::Bench;
use bytes::Bytes;
use crustacean_backup::database::{
    Database, Dialect, Isolation, Privilege, Rows, Selection, Transaction,
};
use crustacean_core::{key::KeyRange, selector::KeySelector, version::Version};
use crustacean_management::maintenance::{EVERY_FAILURE, HEALTHY_ZONE, Maintenance};
use crustacean_runtime::{
    event::{Severity, Value},
    fault::Fault,
    host::Operation,
};
use crustacean_shard_teams::{
    bulletins::{
        Acquaintance, Counter, Directory, Enrolment, Gate, Inquiry, Obituary, Refuge, Registrar,
        Roll, Rolls, Siren, follow_directory, keep_gate, keep_teams_healthy, mourn, serve_teams,
        update_replicas, watch_zone,
    },
    fitness::Ban,
    tracker::Answer,
};
use futures::{
    FutureExt,
    executor::block_on,
    future::{pending, ready},
};

const NOW: i64 = 1000;
const ZONE: &[u8] = b"zone";

#[derive(Default)]
struct Field {
    log: RefCell<Vec<String>>,
    known: Vec<Enrolment>,
    excluded: Vec<Enrolment>,
    failed: Vec<Enrolment>,
    turns: Cell<u32>,
    zones: RefCell<VecDeque<Option<Bytes>>>,
    sheltered: RefCell<Option<Bytes>>,
    commits: RefCell<VecDeque<Fault>>,
    acquaintances: Vec<Acquaintance>,
    fetches: RefCell<VecDeque<Operation<()>>>,
    removals: RefCell<VecDeque<u32>>,
    replicas: i32,
    recorded: i32,
    lacking: RefCell<VecDeque<Answer>>,
    inquiries: RefCell<VecDeque<Inquiry>>,
}

#[derive(Clone)]
struct Yard {
    bench: Bench,
    field: Rc<Field>,
}

impl Yard {
    fn of(field: Field) -> Self {
        Self {
            bench: Bench::seeded(1),
            field: Rc::new(field),
        }
    }

    fn note(&self, act: impl Into<String>) {
        self.field.log.borrow_mut().push(act.into());
    }

    fn done(&self, act: &str) -> Operation<()> {
        self.note(act);
        ready(Ok(())).boxed_local()
    }

    fn log(&self) -> Vec<String> {
        self.field.log.borrow().clone()
    }

    fn told(&self) -> Vec<String> {
        let events = self.bench.events.borrow();
        let kinds = events.iter().map(|event| event.kind.to_string_lossy());
        kinds.map(|kind| kind.into_owned()).collect()
    }

    fn detail(&self, event: usize, name: &str) -> Option<Value> {
        let events = self.bench.events.borrow();
        let details = &events[event].details;
        let found = details
            .iter()
            .find(|detail| detail.name.to_bytes() == name.as_bytes());
        found.map(|detail| detail.value.clone())
    }

    fn turn(&self) -> Operation<()> {
        match self
            .field
            .turns
            .replace(self.field.turns.get().saturating_sub(1))
        {
            0 => ready(Err(Fault::CANCELLED)).boxed_local(),
            _ => ready(Ok(())).boxed_local(),
        }
    }
}

impl Gate for Yard {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn primary(&self) -> Answer {
        Answer::Yes
    }
    fn changed(&self) -> Operation<()> {
        self.turn()
    }
    fn open(&self) -> Rolls {
        Rolls {
            known: self.field.known.len(),
            excluded: self.field.excluded.len(),
            failed: self.field.failed.len(),
        }
    }
    fn enrolment(&self, roll: Roll, place: usize) -> Enrolment {
        match roll {
            Roll::Known => self.field.known[place],
            Roll::Excluded => self.field.excluded[place],
            Roll::Failed => self.field.failed[place],
        }
    }
    fn ban(&self, roll: Roll, place: usize, ban: Ban) {
        self.note(format!("{roll:?} {place} {ban:?}"));
    }
    fn recruit_again(&self) {
        self.note("recruit");
    }
}

fn enrolled(excluded: Answer, failed: Answer, ban: Ban) -> Enrolment {
    Enrolment {
        excluded,
        failed,
        ban,
    }
}

#[test]
fn exclusions_spare_wiggling_servers_and_failures_win() {
    use Answer::{No, Yes};
    let yard = Yard::of(Field {
        turns: Cell::new(1),
        known: vec![
            enrolled(No, No, Ban::Excluded),
            enrolled(No, No, Ban::Wiggling),
            enrolled(Yes, No, Ban::None),
            enrolled(No, Yes, Ban::None),
        ],
        excluded: vec![enrolled(Yes, No, Ban::None), enrolled(Yes, Yes, Ban::None)],
        failed: vec![enrolled(Yes, Yes, Ban::Wiggling)],
        ..Field::default()
    });
    assert_eq!(block_on(keep_gate(yard.clone())), Err(Fault::CANCELLED));
    let expected = [
        "Known 0 None",
        "Excluded 0 Excluded",
        "Failed 0 Failed",
        "recruit",
    ];
    assert_eq!(yard.log(), expected);
    assert_eq!(yard.told(), ["DDExcludedServersChanged"]);
}

impl Database for Yard {
    type Transaction = Self;

    fn begin(&self, _dialect: Dialect) -> Self {
        self.clone()
    }
    fn discard_unbound(&self, _dialect: Dialect) {}
}

impl Transaction for Yard {
    fn claim(&self, privilege: Privilege) -> Result<(), Fault> {
        self.note(format!("{privilege:?}"));
        Ok(())
    }
    fn get(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        assert_eq!(key, HEALTHY_ZONE);
        let zone = self.field.zones.borrow_mut().pop_front();
        ready(zone.ok_or(Fault::CANCELLED)).boxed_local()
    }
    fn property(&self, _key: &[u8]) -> Operation<Option<Bytes>> {
        unimplemented!()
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
        ready(Ok(Version(NOW))).boxed_local()
    }
    fn watch(&self, _key: &[u8]) -> Operation<()> {
        self.done("watch")
    }
    fn set(&self, _key: &[u8], value: &[u8]) -> Result<(), Fault> {
        self.field
            .zones
            .borrow_mut()
            .push_back(Some(Bytes::copy_from_slice(value)));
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
        self.note("commit");
        let refused = self.field.commits.borrow_mut().pop_front();
        ready(refused.map_or(Ok(()), Err)).boxed_local()
    }
    fn committed_version(&self) -> Version {
        unimplemented!()
    }
    fn recover(&self, fault: Fault) -> Operation<()> {
        self.note("recover");
        ready(match fault == Fault::CANCELLED {
            true => Err(fault),
            false => Ok(()),
        })
        .boxed_local()
    }
    fn reset(&self) -> Result<(), Fault> {
        self.note("reset");
        Ok(())
    }
    fn renew(&self) -> Result<(), Fault> {
        Ok(())
    }
}

impl Refuge for Yard {
    type Host = Bench;
    type Database = Self;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn database(&self) -> Self {
        self.clone()
    }
    fn versions_per_second(&self) -> f64 {
        100.0
    }
    fn sheltered_zone(&self) -> Option<Bytes> {
        self.field.sheltered.borrow().clone()
    }
    fn shelter(&self, zone: &[u8]) {
        self.field
            .sheltered
            .replace(Some(Bytes::copy_from_slice(zone)));
    }
    fn end_shelter(&self) {
        self.field.sheltered.replace(None);
    }
}

fn maintained(yard: Yard, zones: &[Option<(&'static [u8], i64)>]) -> Yard {
    zones.iter().for_each(|zone| match zone {
        Some((zone, until)) => {
            let maintenance = Maintenance {
                zone: Bytes::from_static(zone),
                until: Version(*until),
            };
            assert_eq!(maintenance.write(&yard), Ok(()));
        }
        None => yard.field.zones.borrow_mut().push_back(None),
    });
    assert_eq!(block_on(watch_zone(yard.clone())), Err(Fault::CANCELLED));
    yard
}

#[test]
fn maintenance_starts_once_and_ends_by_time_or_by_hand() {
    let yard = maintained(
        Yard::of(Field::default()),
        &[
            Some((ZONE, NOW + 500)),
            Some((ZONE, NOW + 300)),
            Some((ZONE, NOW)),
            Some((ZONE, NOW)),
            Some((ZONE, NOW + 1)),
            None,
            None,
        ],
    );
    let expected = [
        "MaintenanceZoneStart",
        "MaintenanceZoneEndTimeout",
        "MaintenanceZoneStart",
        "MaintenanceZoneEndManualClear",
    ];
    assert_eq!(yard.told(), expected);
    assert_eq!(*yard.bench.pauses.borrow(), [5.0, 3.0, 0.01]);
    assert_eq!(yard.detail(0, "EndVersion"), Some(Value::from(NOW + 500)));
    assert_eq!(yard.field.sheltered.borrow().clone(), None);
}

#[test]
fn a_silenced_cluster_never_times_out() {
    let silenced = Field {
        sheltered: RefCell::new(Some(Bytes::from_static(EVERY_FAILURE))),
        ..Field::default()
    };
    let yard = maintained(Yard::of(silenced), &[Some((EVERY_FAILURE, 0)), None]);
    let expected = [
        "DataDistributionDisabledForStorageServerFailuresStart",
        "DataDistributionDisabledForStorageServerFailuresEnd",
    ];
    assert_eq!(yard.told(), expected);
    assert!(yard.bench.pauses.borrow().is_empty());
}

#[test]
fn a_refused_commit_is_retried_without_a_reset() {
    let refused = Field {
        commits: RefCell::new(VecDeque::from([Fault::violated("refused")])),
        ..Field::default()
    };
    let yard = maintained(Yard::of(refused), &[None, None]);
    let expected = [
        "ReadSystemKeys",
        "LockAware",
        "watch",
        "commit",
        "recover",
        "ReadSystemKeys",
        "LockAware",
        "watch",
        "commit",
        "reset",
        "ReadSystemKeys",
        "LockAware",
        "recover",
    ];
    assert_eq!(yard.log(), expected);
}

impl Registrar for Yard {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn primary(&self) -> Answer {
        Answer::Yes
    }
    fn datacenter(&self) -> Option<Bytes> {
        None
    }
    fn replicas(&self) -> i32 {
        self.field.replicas
    }
    fn prepared(&self) -> Operation<()> {
        self.done("prepared")
    }
    fn calm(&self) -> Operation<()> {
        self.done("calm")
    }
    fn update(&self, replicas: i32) -> Operation<i32> {
        self.note(format!("update {replicas}"));
        ready(Ok(self.field.recorded)).boxed_local()
    }
}

fn updated(replicas: i32, recorded: i32) -> Yard {
    let yard = Yard::of(Field {
        replicas,
        recorded,
        ..Field::default()
    });
    assert_eq!(block_on(update_replicas(yard.clone())), Ok(()));
    yard
}

#[test]
fn replica_counts_are_written_once_the_cluster_is_calm() {
    let changed = updated(3, 2);
    assert_eq!(changed.log(), ["prepared", "calm", "update 3"]);
    assert_eq!(changed.told(), ["DDUpdatingReplicas", "DDUpdatedReplicas"]);
    assert_eq!(changed.detail(1, "OldReplicas"), Some(Value::from(2i64)));
    assert_eq!(
        updated(3, 3).told(),
        ["DDUpdatingReplicas", "DDUpdatedAlready"]
    );
}

impl Directory for Yard {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn interval(&self) -> f64 {
        1.0
    }
    fn fetch(&self) -> Operation<()> {
        self.note("fetch");
        let fetched = self.field.fetches.borrow_mut().pop_front();
        fetched.unwrap_or_else(|| ready(Err(Fault::CANCELLED)).boxed_local())
    }
    fn removed(&self) -> Operation<()> {
        match self.field.removals.borrow_mut().pop_front() {
            Some(_) => self.done("removed"),
            None => pending().boxed_local(),
        }
    }
    fn servers(&self) -> usize {
        self.field.acquaintances.len()
    }
    fn acquaintance(&self, place: usize) -> Acquaintance {
        self.field.acquaintances[place]
    }
    fn announce_change(&self, place: usize) {
        self.note(format!("changed {place}"));
    }
    fn admit(&self, place: usize) {
        self.note(format!("admit {place}"));
    }
    fn close(&self) {
        self.note("close");
    }
}

#[test]
fn a_removal_during_a_fetch_starts_it_again() {
    let yard = Yard::of(Field {
        acquaintances: vec![
            Acquaintance::Foreign,
            Acquaintance::Changed,
            Acquaintance::Unchanged,
            Acquaintance::Recruiting,
            Acquaintance::Unknown,
        ],
        fetches: RefCell::new(VecDeque::from([
            pending().boxed_local(),
            ready(Ok(())).boxed_local(),
        ])),
        removals: RefCell::new(VecDeque::from([1])),
        ..Field::default()
    });
    assert_eq!(
        block_on(follow_directory(yard.clone())),
        Err(Fault::CANCELLED)
    );
    let expected = [
        "fetch",
        "removed",
        "fetch",
        "changed 1",
        "admit 4",
        "close",
        "fetch",
    ];
    assert_eq!(yard.log(), expected);
    assert_eq!(*yard.bench.pauses.borrow(), [1.0, 1.0]);
}

impl Obituary for Yard {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn delay(&self) -> f64 {
        120.0
    }
    fn identity(&self) -> String {
        "team".to_owned()
    }
    fn description(&self) -> String {
        "described".to_owned()
    }
    fn shards(&self) -> Vec<KeyRange> {
        let shard = |begin: &'static [u8], end: &'static [u8]| {
            KeyRange::new(Bytes::from_static(begin), Bytes::from_static(end))
        };
        [shard(b"a", b"b"), shard(b"c", b"d")]
            .into_iter()
            .map(|shard| shard.expect("ordered keys"))
            .collect()
    }
    fn measure(&self, shard: &KeyRange) -> Operation<i64> {
        self.note(format!("measure {}", shard.begin().escape_ascii()));
        ready(Ok(21)).boxed_local()
    }
}

#[test]
fn lost_shards_are_measured_and_summed() {
    let yard = Yard::of(Field::default());
    assert_eq!(block_on(mourn(yard.clone())), Ok(()));
    assert_eq!(yard.log(), ["measure a", "measure c"]);
    assert_eq!(
        yard.told(),
        ["DDShardLost", "DDShardLost", "DDZeroServerLeftInTeam"]
    );
    assert_eq!(yard.detail(2, "TotalBytesLost"), Some(Value::from(42i64)));
    let events = yard.bench.events.borrow();
    assert!(events.iter().all(|event| event.severity == Severity::Alarm));
}

impl Siren for Yard {
    type Host = Bench;

    fn host(&self) -> &Bench {
        &self.bench
    }
    fn patience(&self) -> f64 {
        1.5
    }
    fn lacks_healthy_teams(&self) -> Answer {
        let next = self.field.lacking.borrow_mut().pop_front();
        next.unwrap_or(Answer::No)
    }
    fn changed(&self) -> Operation<()> {
        self.turn()
    }
    fn build(&self) -> Operation<()> {
        self.done("build")
    }
}

#[test]
fn teams_are_built_when_none_stays_healthy() {
    let yard = Yard::of(Field {
        lacking: RefCell::new(VecDeque::from([Answer::Yes, Answer::Yes, Answer::No])),
        turns: Cell::new(2),
        ..Field::default()
    });
    assert_eq!(
        block_on(keep_teams_healthy(yard.clone())),
        Err(Fault::CANCELLED)
    );
    assert_eq!(yard.log(), ["build"]);
    assert_eq!(*yard.bench.pauses.borrow(), [1.5]);
    assert_eq!(yard.told(), ["DDMonitorHealthyTeamsStart"]);
}

impl Counter for Yard {
    fn next(&self) -> Operation<()> {
        match self.field.inquiries.borrow().is_empty() {
            true => ready(Err(Fault::CANCELLED)).boxed_local(),
            false => ready(Ok(())).boxed_local(),
        }
    }
    fn inquiry(&self) -> Inquiry {
        let next = self.field.inquiries.borrow_mut().pop_front();
        next.expect("an inquiry")
    }
    fn answer_by_servers(&self) {
        self.note("by servers");
    }
    fn seek(&self) {
        self.note("by worth");
    }
}

#[test]
fn requests_are_told_apart() {
    let yard = Yard::of(Field {
        inquiries: RefCell::new(VecDeque::from([Inquiry::ByWorth, Inquiry::ByServers])),
        ..Field::default()
    });
    assert_eq!(block_on(serve_teams(yard.clone())), Err(Fault::CANCELLED));
    assert_eq!(yard.log(), ["by worth", "by servers"]);
}
