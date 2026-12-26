mod shelf;

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Dialect, Transaction};
use crustacean_core::{error::ErrorCode, key::KeyRange, tuple};
use crustacean_management::idempotency::Estimating;
use crustacean_runtime::{
    event::Event,
    fault::Fault,
    host::{Host, Odds, Operation, Setting, Site},
    priority::Priority,
};
use crustacean_tenancy::{
    book::{Book, Local},
    cache::{
        registrar::{Precinct, Registrar, Rhythm},
        roll::{Entrant, Novelty, Quota, Roll},
    },
    entry::{Latch, TenantEntry},
};
use futures::{
    FutureExt,
    future::{LocalBoxFuture, pending},
};
use shelf::{Draft, Fate, Shelf, done, text};

const MISSING: &[u8] = b"missing";

thread_local! {
    static FAULTS: Cell<u32> = const { Cell::new(0) };
}

impl Estimating for Draft {
    fn estimated_bytes(&self, range: &KeyRange) -> Operation<i64> {
        let faults = FAULTS.get();
        FAULTS.set(faults.saturating_sub(1));
        let rows = self.scan(range, usize::MAX);
        async move {
            let rows = rows.await?.every();
            let is_missing = rows.iter().any(|row| row.key == MISSING);
            match (faults, is_missing) {
                (1.., _) => Err(Fault::genuine(ErrorCode::NOT_COMMITTED)),
                (0, true) => Err(Fault::genuine(ErrorCode::TENANT_NOT_FOUND)),
                (0, false) => {
                    let sizes = rows.iter().map(|row| row.key.len() + row.value.len());
                    Ok(sizes.sum::<usize>() as i64)
                }
            }
        }
        .boxed_local()
    }
}

type Step = Box<dyn FnOnce(&Village)>;

#[derive(Default)]
struct Grounds {
    fate: Fate,
    metadata: Shelf,
    data: RefCell<BTreeMap<i64, Shelf>>,
    now: Cell<f64>,
    steps: RefCell<Vec<Step>>,
    welcomed: RefCell<Vec<Bytes>>,
}

#[derive(Clone, Default)]
struct Village(Rc<Grounds>);

impl Host for Village {
    fn setting(&self) -> Setting {
        Setting::Simulated
    }
    fn spawn(&self, _task: LocalBoxFuture<'static, ()>) {}
    fn now(&self) -> f64 {
        self.0.now.get()
    }
    fn priority(&self) -> Priority {
        Priority::DEFAULT_DELAY
    }
    fn set_priority(&self, _priority: Priority) {}
    fn pause(&self, seconds: f64, _priority: Priority) -> Operation<()> {
        self.0.now.set(self.now() + seconds);
        let step = self.0.steps.borrow_mut().pop();
        match step {
            Some(step) => {
                step(self);
                done(Ok(()))
            }
            None => pending().boxed_local(),
        }
    }
    fn pause_about(&self, seconds: f64, priority: Priority) -> Operation<()> {
        self.pause(seconds, priority)
    }
    fn hand_over(&self, _priority: Priority) -> Operation<()> {
        done(Ok(()))
    }
    fn give_way(&self, _priority: Priority) -> Option<Operation<()>> {
        None
    }
    fn breathe(&self) -> Option<Operation<()>> {
        None
    }
    fn misbehaves(&self, _site: Site, _odds: Odds) -> bool {
        false
    }
    fn uniform(&self) -> f64 {
        0.5
    }
    fn between(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn skewed(&self, range: Range<i64>) -> i64 {
        range.start
    }
    fn report(&self, event: Event) {
        self.0.fate.report(event);
    }
}

impl Precinct for Village {
    type Transaction = Draft;

    fn id(&self) -> [u64; 2] {
        [1, 0]
    }
    fn rhythm(&self) -> Rhythm {
        Rhythm {
            listing: 5,
            measuring: 60,
            allotting: 10,
            reporting: 300,
            most_tenants: 5,
        }
    }
    fn discard_unbound(&self, _dialect: Dialect) {}
    fn begin(&self, _dialect: Dialect) -> Draft {
        self.0.metadata.draft(&self.0.fate)
    }
    fn begin_in(&self, tenant: i64) -> Draft {
        let missing = Shelf::default();
        missing.put(MISSING, Bytes::new());
        let data = self.0.data.borrow();
        data.get(&tenant).unwrap_or(&missing).draft(&self.0.fate)
    }
    fn welcome(&self, prefix: &Bytes) {
        self.0.welcomed.borrow_mut().push(prefix.clone());
    }
}

impl Village {
    fn book(&self, change: impl FnOnce(&Book<Draft, Local>)) {
        let draft = self.0.metadata.draft(&self.0.fate);
        change(&Book::of(&draft));
        let committed = draft.commit().now_or_never().unwrap();
        committed.unwrap();
    }

    fn found(&self, id: i64, group: Option<&'static str>, bytes: usize) {
        let entry = TenantEntry {
            id,
            name: Bytes::from(format!("tenant{id}")),
            group: group.map(text),
            latch: Latch::Unlocked,
            holder: None,
            revision: 0,
        };
        self.book(|book| book.write(&entry).unwrap());
        let data = Shelf::default();
        data.put(b"k", Bytes::from(vec![0; bytes - 1]));
        self.0.data.borrow_mut().insert(id, data);
    }

    fn raze(&self, id: i64) {
        self.book(|book| book.erase(id).unwrap());
        self.0.data.borrow_mut().remove(&id);
    }

    fn allot(&self, group: &str, bytes: i64) {
        let key = [
            b"\xff/tenant/storageQuota/",
            &tuple::bytes(group.as_bytes())[..],
        ]
        .concat();
        self.0.metadata.put(&key, tuple::of_integer(bytes));
    }

    fn lift(&self, group: &str) {
        let key = [
            b"\xff/tenant/storageQuota/",
            &tuple::bytes(group.as_bytes())[..],
        ]
        .concat();
        self.0.metadata.remove(&key);
    }

    fn then<const N: usize>(&self, steps: [Step; N]) {
        self.0.steps.borrow_mut().extend(steps.into_iter().rev());
    }

    fn events(&self, kind: &str) -> usize {
        let events = self.0.fate.events();
        events.iter().filter(|event| *event == kind).count()
    }
}

fn over_quota(registrar: &Registrar<Village>) -> BTreeSet<i64> {
    registrar.roll().over_quota().into_iter().collect()
}

fn entrant(id: i64) -> Entrant {
    Entrant { id, group: None }
}

fn inside(id: i64) -> Vec<u8> {
    [&id.to_be_bytes()[..], b"key"].concat()
}

#[test]
fn a_key_belongs_to_the_tenant_whose_prefix_it_has() {
    let mut roll = Roll::begun(7);
    let ids = [3, 9, 256];
    ids.iter().for_each(|id| roll.enter(&entrant(*id)).unwrap());
    (0..300).for_each(|id| {
        let owner = [3, 9, 256].contains(&id).then_some(id);
        assert_eq!(roll.owner(&inside(id)), owner);
        assert_eq!(roll.owner(&id.to_be_bytes()), owner);
        assert_eq!(roll.owner(&id.to_be_bytes()[..7]), None);
    });
    assert_eq!(roll.owner(b""), None);
    assert_eq!(roll.owner(b"\xff"), None);
    assert!(roll.enter(&entrant(9)).is_err());
}

#[test]
fn a_sweep_removes_the_tenants_it_did_not_meet() {
    let mut roll = Roll::begun(41);
    (0..64).for_each(|id| roll.enter(&entrant(id)).unwrap());
    roll.start_sweep();
    let met = (0..64).filter(|id| id % 3 != 0);
    met.for_each(|id| assert_eq!(roll.meet(&entrant(id)), Ok(Novelty::Known)));
    assert_eq!(roll.meet(&entrant(70)), Ok(Novelty::New));
    assert_eq!(roll.finish_sweep(), 22);
    (0..64).for_each(|id| assert_eq!(roll.owner(&inside(id)).is_some(), id % 3 != 0));
    assert_eq!(roll.owner(&inside(70)), Some(70));
}

#[test]
fn a_roll_is_described_as_upstream_describes_it() {
    let mut roll = Roll::begun(12);
    assert_eq!(roll.description(), "@Generation: 12 ");
    let ids = [5, 2];
    ids.iter().for_each(|id| roll.enter(&entrant(*id)).unwrap());
    let expected =
        "@Generation: 12 ID: 2 Prefix: \0\0\0\0\0\0\0\u{2}, ID: 5 Prefix: \0\0\0\0\0\0\0\u{5}";
    assert_eq!(roll.description(), expected);
}

#[test]
fn a_group_without_a_quota_is_never_over_it() {
    let mut roll = Roll::begun(0);
    let [large, small] = ["large", "small"].map(text);
    let member = |id, group: &Bytes| Entrant {
        id,
        group: Some(group.clone()),
    };
    let members = [(1, &large), (2, &small), (3, &large)];
    members
        .iter()
        .for_each(|(id, group)| roll.enter(&member(*id, group)).unwrap());
    roll.allowance(&large).usage = 100;
    roll.allowance(&small).usage = 100;
    assert_eq!(roll.over_quota(), []);
    let quota = |group: &Bytes, bytes| Quota {
        group: group.clone(),
        bytes,
    };
    roll.allot(vec![quota(&large, 99), quota(&small, 100)]);
    let over: BTreeSet<i64> = roll.over_quota().into_iter().collect();
    assert_eq!(over, BTreeSet::from([1, 3]));
    roll.allot(vec![quota(&small, 5)]);
    assert_eq!(roll.over_quota(), [2]);
}

#[test]
fn building_reads_every_tenant_once() {
    let village = Village::default();
    village.found(4, Some("a"), 10);
    village.found(6, None, 10);
    let registrar = Registrar::new(village.clone(), 3);
    let built = registrar.clone().build().now_or_never();
    assert_eq!(built, Some(Ok(())));
    assert_eq!(registrar.roll().owner(&inside(4)), Some(4));
    assert_eq!(registrar.roll().owner(&inside(6)), Some(6));
    assert_eq!(registrar.roll().owner(&inside(5)), None);
    assert_eq!(registrar.roll().tenants_of(&text("a")), [4]);
    assert_eq!(village.events("TenantFound"), 2);
    assert!(village.0.welcomed.borrow().is_empty());
}

#[test]
fn too_many_tenants_are_refused() {
    let village = Village::default();
    (0..6).for_each(|id| village.found(id, None, 10));
    let registrar = Registrar::new(village, 3);
    let built = registrar.build().now_or_never().unwrap();
    assert!(built.is_err());
}

#[test]
fn the_monitor_follows_new_and_deleted_tenants() {
    let village = Village::default();
    village.found(4, None, 10);
    let registrar = Registrar::new(village.clone(), 3);
    registrar.clone().build().now_or_never().unwrap().unwrap();
    village.then([
        Box::new(|village| village.found(8, None, 10)),
        Box::new(|village| village.raze(4)),
        Box::new(|_| {}),
    ]);
    assert_eq!(registrar.clone().watch_tenants().now_or_never(), None);
    let expected = [Bytes::copy_from_slice(&8_i64.to_be_bytes())];
    assert_eq!(*village.0.welcomed.borrow(), expected);
    assert_eq!(registrar.roll().owner(&inside(4)), None);
    assert_eq!(registrar.roll().owner(&inside(8)), Some(8));
    assert_eq!(village.events("TenantCache"), 2);
    assert_eq!(village.0.now.get(), 20.0);
}

#[test]
fn groups_over_their_quota_are_found_and_released() {
    let village = Village::default();
    village.found(1, Some("full"), 60);
    village.found(2, Some("full"), 50);
    village.found(3, Some("free"), 500);
    let registrar = Registrar::new(village.clone(), 3);
    registrar.clone().build().now_or_never().unwrap().unwrap();
    FAULTS.set(2);
    assert_eq!(registrar.clone().watch_usage().now_or_never(), None);
    assert_eq!(registrar.roll().allowance(&text("full")).usage, 110);
    assert_eq!(registrar.roll().allowance(&text("free")).usage, 500);
    assert_eq!(village.events("TenantCacheGetStorageUsageError"), 2);
    assert_eq!(over_quota(&registrar), BTreeSet::new());
    village.allot("full", 109);
    assert_eq!(registrar.clone().watch_quotas().now_or_never(), None);
    assert_eq!(over_quota(&registrar), BTreeSet::from([1, 2]));
    village.lift("full");
    assert_eq!(registrar.clone().watch_quotas().now_or_never(), None);
    assert_eq!(over_quota(&registrar), BTreeSet::new());
}

#[test]
fn a_deleted_tenant_leaves_its_group_when_it_is_measured() {
    let village = Village::default();
    village.found(1, Some("group"), 60);
    village.found(2, Some("group"), 50);
    let registrar = Registrar::new(village.clone(), 3);
    registrar.clone().build().now_or_never().unwrap().unwrap();
    village.raze(1);
    assert_eq!(registrar.clone().watch_usage().now_or_never(), None);
    assert_eq!(registrar.roll().tenants_of(&text("group")), [2]);
    assert_eq!(registrar.roll().allowance(&text("group")).usage, 50);
    assert_eq!(village.events("TenantCacheGetStorageUsageError"), 0);
}

#[test]
fn usage_is_reported_only_now_and_then() {
    let village = Village::default();
    village.found(1, Some("group"), 60);
    village.0.now.set(1000.0);
    let registrar = Registrar::new(village.clone(), 3);
    registrar.clone().build().now_or_never().unwrap().unwrap();
    village.then([(); 6].map(|()| Box::new(|_: &Village| {}) as Step));
    assert_eq!(registrar.watch_usage().now_or_never(), None);
    assert_eq!(village.events("StorageUsageUpdated"), 2);
}
