mod bench;

use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    database::{Database, Dialect, Transaction, transact},
    task_bucket::{
        agent::{Activity, Work},
        bucket::{Bucket, Parameters, Standing, Stock, Validity},
        milestone::Progress,
        task::{DONE, Description, PRIORITY, Priority, SCHEDULED, Task, VALID_KEY, bind},
        workshop::Workshop,
    },
};
use crustacean_core::{error::ErrorCode, version::Version};
use crustacean_runtime::{fault::Fault, host::Host, priority::Priority as Urgency};

use bench::{
    Bench, Dice,
    desk::{Desk, ENDLESS, Paper, TIDY, receipt},
    shown,
    store::{Attempt, Store},
};

const PATIENT: u32 = 1_000_000;
const HASTY: u32 = 400;
const CONDITION: &[u8] = b"condition";

struct Office {
    bench: Bench,
    store: Store,
    desk: Desk,
    _clock: Actor<()>,
}

impl Office {
    fn open(seed: u64, timeout_versions: u32) -> Self {
        let bench = Bench::new(&Dice::seeded(seed));
        let store = Store::new(&bench);
        let (clock, ticking) = (bench.clone(), store.clone());
        Self {
            desk: Desk::new(&bench, timeout_versions),
            _clock: Actor::launch(async move {
                loop {
                    clock.pause(0.001, Urgency::DEFAULT_DELAY).await?;
                    ticking.set(b"tick", Bytes::new());
                }
            }),
            store,
            bench,
        }
    }

    fn commit<T: Clone + 'static>(
        &self,
        work: impl AsyncFn(&Desk, &Attempt) -> Result<T, Fault> + 'static,
    ) -> Result<T, Fault> {
        let (desk, store) = (self.desk.clone(), self.store.calm());
        self.bench.finish(&Actor::launch(async move {
            transact(&store, async |transaction| {
                desk.bucket.access.claim(transaction)?;
                work(&desk, transaction).await
            })
            .await
        }))
    }

    fn rest(&self, seconds: f64) {
        let pause = self.bench.after(seconds);
        self.bench.finish(&Actor::launch(pause)).unwrap();
    }

    fn add(&self, task: Paper) -> Bytes {
        self.commit(async move |desk, transaction| desk.bucket.add(desk, transaction, &task))
            .unwrap()
    }

    fn stock(&self) -> Stock {
        self.commit(async |desk, transaction| desk.bucket.stock(transaction).await)
            .unwrap()
    }

    fn task_count(&self) -> i64 {
        self.commit(async |desk, transaction| desk.bucket.task_count(transaction).await)
            .unwrap()
    }

    fn claim(&self) -> Option<Paper> {
        self.commit(async |desk, transaction| desk.bucket.claim_one(desk, transaction).await)
            .unwrap()
    }

    fn work_until_empty(&self) {
        while self.stock() == Stock::Filled {
            self.rest(0.5);
        }
    }
}

fn named(kind: &[u8], name: u64, priority: Priority) -> Paper {
    let task = Paper::described(&Description {
        kind,
        version: 1,
        done: b"",
        priority,
    });
    task.set(b"name", name.to_string().as_bytes());
    task
}

fn prefix_of(bucket: &Bucket) -> Vec<u8> {
    bucket.space.key().to_vec()
}

#[test]
fn a_task_is_stored_by_priority() {
    let office = Office::open(1, PATIENT);
    let key = office.add(named(TIDY, 7, Priority(1)));
    let stored: Vec<(Vec<u8>, Bytes)> = office
        .store
        .rows()
        .into_iter()
        .filter(|(key, _)| key.starts_with(b"desk\x01tasks\0"))
        .map(|(key, value)| (key.to_vec(), value))
        .collect();
    let space = [
        &prefix_of(&office.desk.bucket)[..],
        b"\x01avp\0\x15\x01\x01",
        &key,
        b"\0",
    ]
    .concat();
    let row = |name: &[u8], value: &'static [u8]| {
        let name = [&space[..], b"\x01", name, b"\0"].concat();
        (name, Bytes::from_static(value))
    };
    let count = [&prefix_of(&office.desk.bucket)[..], b"\x01task_count\0"].concat();
    assert_eq!(key.len(), 32);
    assert_eq!(
        stored,
        [
            row(b"name", b"7"),
            row(b"priority", b"\x01\0\0\0\0\0\0\0"),
            row(b"type", b"tidy"),
            row(b"version", b"\x01\0\0\0"),
            (count, Bytes::from_static(b"\x01\0\0\0\0\0\0\0")),
        ]
    );
}

#[test]
fn urgent_tasks_are_claimed_first() {
    let office = Office::open(2, PATIENT);
    (0..5).for_each(|name| {
        office.add(named(TIDY, name, Priority::LOWEST));
    });
    office.add(named(TIDY, 9, Priority(1)));
    let claimed = office.claim().unwrap();
    assert_eq!(claimed.find(b"name").unwrap(), "9");
    assert_eq!(claimed.find(PRIORITY).unwrap()[0], 1);
}

#[test]
fn every_task_is_finished_once() {
    (1..25).for_each(|seed| {
        let office = Office::open(seed, HASTY);
        let names = 0..12;
        names.clone().for_each(|name| {
            office.add(named(TIDY, name, Priority((name % 2) as u32)));
        });
        let agents = [(); 3].map(|()| office.desk.hire(&office.store));
        office.work_until_empty();
        assert!(agents.iter().all(|agent| agent.outcome().is_none()));
        names.for_each(|name| {
            let task = named(TIDY, name, Priority::LOWEST);
            assert_eq!(office.store.number(&receipt(&task)), 1, "seed {seed}");
        });
        assert_eq!(office.task_count(), 0);
        assert!(office.bench.errors().is_empty());
    });
}

#[test]
fn a_task_outlives_the_agent_that_claimed_it() {
    let office = Office::open(3, HASTY);
    office.add(named(TIDY, 1, Priority::LOWEST));
    office.claim().unwrap();
    let agent = office.desk.hire(&office.store);
    office.work_until_empty();
    assert!(agent.outcome().is_none());
    let task = named(TIDY, 1, Priority::LOWEST);
    assert_eq!(office.store.number(&receipt(&task)), 1);
}

#[test]
fn a_long_task_keeps_its_claim() {
    let office = Office::open(4, HASTY);
    office.store.set(CONDITION, Bytes::from_static(b"on"));
    let task = named(ENDLESS, 1, Priority::LOWEST);
    bind(&task, CONDITION, b"on");
    office.add(task);
    let agents = [(); 2].map(|()| office.desk.hire(&office.store.calm()));
    office.rest(30.0);
    assert_eq!(office.desk.executed.get(), 1);
    assert_eq!(office.stock(), Stock::Filled);
    drop(agents);
    assert_eq!(*office.desk.blamed.borrow(), [Fault::CANCELLED]);
}

#[test]
fn a_task_without_its_condition_is_dropped() {
    let office = Office::open(5, HASTY);
    office.store.set(CONDITION, Bytes::from_static(b"new"));
    let task = named(TIDY, 1, Priority::LOWEST);
    bind(&task, CONDITION, b"old");
    office.add(task.clone());
    let agent = office.desk.hire(&office.store);
    office.work_until_empty();
    drop(agent);
    assert_eq!(office.desk.executed.get(), 0);
    assert_eq!(office.store.number(&receipt(&task)), 0);
    let events = office.bench.events(c"TaskBucketTaskVerifyAbortedTask");
    assert_eq!(
        shown(&events[0]),
        [
            "Task=tidy",
            "ReservedTaskParamValidKey=condition",
            "ReservedTaskParamValidValue=old",
            "KeyValue=new",
        ]
    );
}

#[test]
fn a_task_cannot_depend_on_a_missing_key() {
    let office = Office::open(6, HASTY);
    let task = named(TIDY, 1, Priority::LOWEST);
    let added = office.commit(async move |desk, transaction| {
        let key = Bytes::from_static(CONDITION);
        let bucket = &desk.bucket;
        bucket.add_validated(desk, transaction, &task, &key).await
    });
    assert_eq!(added.unwrap_err().code, ErrorCode::INVALID_OPTION_VALUE);
    assert_eq!(office.bench.errors().len(), 1);
}

#[test]
fn a_scheduled_task_waits_for_its_version() {
    let office = Office::open(7, HASTY);
    let task = named(TIDY, 1, Priority::LOWEST);
    let Version(now) = office
        .commit(async |_, transaction| transaction.read_version().await)
        .unwrap();
    let scheduled = crustacean_backup::config::packed_number(now + 2_000);
    task.set(SCHEDULED, &scheduled);
    office.add(task);
    assert!(office.claim().is_none());
    office.rest(3.0);
    assert!(office.claim().is_some());
}

#[test]
fn a_paused_bucket_rests() {
    let office = Office::open(8, HASTY);
    office
        .commit(async |desk, transaction| desk.bucket.pause(transaction))
        .unwrap();
    office.add(named(TIDY, 1, Priority::LOWEST));
    let agent = office.desk.hire(&office.store);
    office.rest(5.0);
    assert_eq!(office.desk.executed.get(), 0);
    office
        .commit(async |desk, transaction| desk.bucket.resume(transaction))
        .unwrap();
    office.work_until_empty();
    drop(agent);
    assert!(office.desk.executed.get() > 0);
}

#[test]
fn a_joined_milestone_waits_for_every_part() {
    (1..25).for_each(|seed| {
        let office = Office::open(seed, HASTY);
        let last = named(TIDY, 99, Priority::LOWEST);
        let (whole, parts) = office
            .commit({
                let last = last.clone();
                async move |desk, transaction| {
                    let whole = desk.milestones.create(desk, transaction)?;
                    let parts = [
                        desk.milestones.create(desk, transaction)?,
                        desk.milestones.create(desk, transaction)?,
                    ];
                    let joining = whole.clone();
                    joining
                        .join(desk.clone(), transaction.clone(), parts.to_vec())
                        .await?;
                    let reacting = whole.clone();
                    let task = desk.blank_task();
                    last.parameters()
                        .iter()
                        .for_each(|row| task.set(&row.key, &row.value));
                    reacting
                        .react_by_adding(desk.clone(), transaction.clone(), task)
                        .await?;
                    Ok((whole, parts))
                }
            })
            .unwrap();
        let progress = |milestone: &crustacean_backup::task_bucket::milestone::Milestone| {
            let milestone = milestone.clone();
            office
                .commit(async move |_, transaction| milestone.progress(transaction).await)
                .unwrap()
        };
        let agent = office.desk.hire(&office.store);
        parts.iter().enumerate().for_each(|(name, part)| {
            assert_eq!(progress(&whole), Progress::Blocked);
            assert_eq!(office.store.number(&receipt(&last)), 0);
            let task = named(TIDY, name as u64, Priority::LOWEST);
            task.set(DONE, part.key());
            office.add(task);
            office.work_until_empty();
        });
        assert_eq!(progress(&whole), Progress::Reached);
        assert_eq!(office.store.number(&receipt(&last)), 1);
        let milestones = office
            .commit(async |desk, transaction| desk.milestones.stock(transaction).await)
            .unwrap();
        assert_eq!(milestones, Stock::Empty);
        drop(agent);
    });
}

#[test]
fn a_task_without_a_condition_cannot_be_extended() {
    let office = Office::open(9, PATIENT);
    office.add(named(TIDY, 1, Priority::LOWEST));
    let task = office.claim().unwrap();
    let old = task.deadline();
    task.set(b"name", b"2");
    let deadline = office
        .commit({
            let task = task.clone();
            async move |desk, transaction| {
                desk.bucket
                    .extend(desk, transaction, &task, Parameters::Updated, None)
                    .await
            }
        })
        .unwrap_err();
    assert_eq!(deadline.code, ErrorCode(2382));
    assert_eq!(task.deadline(), old);
    let standing = office
        .commit(async move |desk, transaction| desk.bucket.standing(transaction, &task).await)
        .unwrap();
    assert_eq!(standing, Standing::Running);
}

#[test]
fn an_extension_saves_changed_parameters() {
    let office = Office::open(10, PATIENT);
    office.store.set(CONDITION, Bytes::from_static(b"on"));
    let added = named(TIDY, 1, Priority::LOWEST);
    bind(&added, CONDITION, b"on");
    office.add(added);
    let task = office.claim().unwrap();
    task.set(b"name", b"2");
    let (extended, wanted) = (task.clone(), Version(task.deadline().0 + 10));
    let deadline = office
        .commit(async move |desk, transaction| {
            let bucket = &desk.bucket;
            bucket
                .extend(
                    desk,
                    transaction,
                    &extended,
                    Parameters::Updated,
                    Some(wanted),
                )
                .await
        })
        .unwrap();
    assert_eq!(deadline, wanted);
    let left = task.clone();
    let standing = office
        .commit(async move |desk, transaction| desk.bucket.standing(transaction, &left).await)
        .unwrap();
    assert_eq!(standing, Standing::Finished);
    task.postpone(deadline);
    let validity = office
        .commit(async move |desk, transaction| {
            desk.bucket.keep_running(desk, transaction, &task).await?;
            desk.bucket.verify(desk.host(), transaction, &task).await
        })
        .unwrap();
    assert_eq!(validity, Validity::Valid);
    let saved = office.store.rows().into_iter().any(|(key, value)| {
        key.ends_with(b"\x01name\0")
            && value == "2"
            && key.windows(4).any(|part| part == b"\x01to\0")
    });
    assert!(saved);
}

#[test]
fn activity_needs_an_agent() {
    let office = Office::open(11, HASTY);
    let checking = Actor::launch(office.desk.agent(&office.store).check_activity());
    assert_eq!(office.bench.finish(&checking).unwrap(), Activity::Idle);
    let agent = office.desk.hire(&office.store);
    let checking = Actor::launch(office.desk.agent(&office.store).check_activity());
    assert_eq!(office.bench.finish(&checking).unwrap(), Activity::Active);
    drop(agent);
}

#[test]
fn a_single_step_of_work_reports_what_it_did() {
    let office = Office::open(12, HASTY);
    let step = || {
        let agent = office.desk.agent(&office.store);
        let step = Actor::launch(agent.work_once());
        office.bench.finish(&step).unwrap()
    };
    assert_eq!(step(), Work::Nothing);
    office.add(named(TIDY, 1, Priority::LOWEST));
    assert_eq!(step(), Work::Done);
}

#[test]
fn an_unknown_kind_of_task_is_left_alone() {
    let office = Office::open(13, PATIENT);
    let task = named(b"unheard", 1, Priority::LOWEST);
    let perform = Actor::launch(office.desk.agent(&office.store).perform(task));
    assert_eq!(office.bench.finish(&perform).unwrap(), Work::Nothing);
    let transaction = office.store.begin(Dialect::ReadsItsWrites);
    assert_eq!(transaction.committed_version(), Version(-1));
    assert!(named(TIDY, 1, Priority::LOWEST).find(VALID_KEY).is_none());
}
