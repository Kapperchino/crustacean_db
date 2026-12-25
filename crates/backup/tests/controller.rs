mod bench;

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    rc::{Rc, Weak},
};

use bench::{Bench, Dice, store::Store};
use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    restore::{
        asset::Rebasing,
        controller::{
            Appointment, Brief, Controller, Ending, FileUse, Fleet, Insertions, Inventory, Knobs,
            Load, Recruit, Skyline,
        },
        loader::Cargo,
        plan::{BackupFile, Contents},
        ranges::RangeVersions,
        role::{Counters, Novelty, RoleKnobs, Surroundings, Title, Usage},
        routes::Routes,
        samples::Sample,
    },
    uid::Uid,
};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::FutureExt;

const TRIGGER: &[u8] = b"\xff\x02/restoreRequestTrigger";
const ORDER: &[u8] = b"\xff\x02/restoreRequests/0";
const DONE: &[u8] = b"\xff\x02/restoreRequestDone";
const OUTAGE: ErrorCode = ErrorCode(1100);
const DAMAGED: &[u8] = b"damaged";
const LOADERS: usize = 3;
const APPLIERS: usize = 2;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Step {
    Prepared(Title, i32),
    Loaded(i32, Bytes),
    Sent(i32, Cargo),
    Applying(i32),
    Applied(i32),
    Concluded(i32),
    Finished(Title, Ending),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Weather {
    Calm,
    Outage,
}

#[derive(Clone)]
struct Conditions {
    weather: Weather,
    added: Bytes,
    removed: &'static [u8],
    target: Version,
    range_files: FileUse,
    log_files: FileUse,
}

impl Default for Conditions {
    fn default() -> Self {
        Self {
            weather: Weather::Calm,
            added: Bytes::new(),
            removed: b"",
            target: Version(195),
            range_files: FileUse::Used,
            log_files: FileUse::Used,
        }
    }
}

struct Ignored;

impl Counters for Ignored {
    fn add(&self, _counter: usize, _amount: i64) {}
}

#[derive(Clone)]
struct Squad {
    bench: Bench,
    store: Store,
    files: Rc<Vec<BackupFile>>,
    workers: Rc<[Uid]>,
    conditions: Conditions,
    messages: Rc<Cell<u64>>,
    journal: Rc<RefCell<Vec<Step>>>,
    controller: Rc<RefCell<Weak<Controller<Squad>>>>,
}

impl Squad {
    fn note(&self, step: Step) {
        self.journal.borrow_mut().push(step);
    }

    fn used_files(&self) -> impl Iterator<Item = &BackupFile> {
        self.files.iter().filter(|file| {
            let file_use = match file.contents {
                Contents::Rows => self.conditions.range_files,
                Contents::Log => self.conditions.log_files,
            };
            file.bytes > 0 && file_use == FileUse::Used
        })
    }

    fn answered<T: 'static>(&self, step: Option<Step>, answer: T) -> Operation<T> {
        let (squad, pause) = (self.clone(), self.bench.soon());
        async move {
            pause.await?;
            step.into_iter().for_each(|step| squad.note(step));
            Ok(answer)
        }
        .boxed_local()
    }
}

impl Surroundings for Squad {
    type Host = Bench;
    type Database = Store;
    type Counters = Ignored;

    fn host(&self) -> &Bench {
        &self.bench
    }

    fn database(&self) -> &Store {
        &self.store
    }

    fn counters(&self, _batch: i32) -> Ignored {
        Ignored
    }

    fn usage(&self) -> Option<Usage> {
        None
    }

    fn process_memory(&self) -> i64 {
        [0, 1_000_000_000][self.bench.dice.below(2) as usize]
    }

    fn unique_id(&self) -> Uid {
        Uid([self.bench.dice.roll(), 0])
    }
}

impl Fleet for Squad {
    type Order = Bytes;

    fn workers(&self) -> &[Uid] {
        &self.workers
    }

    fn recruit(&self, appointments: Vec<Appointment>) -> Operation<Vec<Recruit>> {
        let recruits = appointments
            .iter()
            .map(|appointment| Recruit {
                title: appointment.title,
                id: Uid([appointment.position as u64, 1]),
            })
            .collect();
        self.answered(None, recruits)
    }

    fn read_order(&self, stored: &Bytes) -> Result<Bytes, Fault> {
        match stored.as_ref() {
            DAMAGED => Err(Fault::INTERNAL),
            _ => Ok(stored.clone()),
        }
    }

    fn describe(&self, order: &Bytes) -> String {
        order.escape_ascii().to_string()
    }

    fn brief(&self, _order: &Bytes) -> Result<Brief, Fault> {
        Ok(Brief {
            id: Uid([1, 2]),
            url: Bytes::from_static(b"backup-url"),
            target: self.conditions.target,
            range: KeyRange::new(Bytes::from_static(b"a"), Bytes::from_static(b"m"))
                .expect("the range is in order"),
            rebasing: Rebasing::new(self.conditions.added.clone(), self.conditions.removed)?,
        })
    }

    fn take_inventory(&self, _order: &Bytes) -> Operation<Inventory> {
        let pause = self.bench.soon();
        let inventory = match self.conditions.weather {
            Weather::Outage => Err(Fault::genuine(OUTAGE)),
            Weather::Calm => Ok(Inventory {
                target: self.conditions.target,
                description: Bytes::from_static(b"a backup"),
                files: self.files.to_vec(),
            }),
        };
        async move {
            pause.await?;
            inventory
        }
        .boxed_local()
    }

    fn rows_range(&self, _order: &Bytes, _file: &BackupFile) -> Operation<KeyRange> {
        self.answered(None, KeyRange::everything())
    }

    fn share_ranges(&self, ranges: &RangeVersions) -> Operation<()> {
        let rows = self.used_files();
        let versions = rows
            .filter(|file| file.contents == Contents::Rows)
            .map(|file| file.version);
        let latest = versions.max().unwrap_or(Version(0));
        assert!(ranges.entries().all(|(_, version)| version == latest));
        self.answered(None, ())
    }

    fn prepare(&self, title: Title, batch: i32) -> Operation<()> {
        self.answered(Some(Step::Prepared(title, batch)), ())
    }

    fn load(&self, _order: &Bytes, batch: i32, loads: &[Load]) -> Operation<Vec<Novelty>> {
        let controller = self.controller.borrow().upgrade().expect("it is running");
        loads.iter().for_each(|load| {
            let message = self.messages.replace(self.messages.get() + 1);
            let sample = Sample {
                key: Bytes::from(format!("k{:02}", self.bench.dice.below(30))),
                bytes: 1 + load.file.bytes,
            };
            let recorded = controller.sample(batch, Uid([message, 3]), [sample]);
            assert_eq!(recorded, Ok(Novelty::New));
            assert!(load.asset.begin <= load.file.end && load.file.begin < load.asset.end);
            self.note(Step::Loaded(batch, load.asset.name.clone()));
        });
        self.answered(None, vec![Novelty::New; loads.len()])
    }

    fn send(&self, batch: i32, cargo: Cargo, routes: &Routes) -> Operation<()> {
        assert!((1..=APPLIERS).contains(&routes.appliers().count()));
        self.answered(Some(Step::Sent(batch, cargo)), ())
    }

    fn apply(&self, batch: i32) -> Operation<Vec<Novelty>> {
        self.note(Step::Applying(batch));
        self.answered(Some(Step::Applied(batch)), vec![Novelty::New; APPLIERS])
    }

    fn adjust_rates(&self, _batch: i32, megabytes: &[f64]) -> Operation<Vec<f64>> {
        assert!(megabytes.iter().sum::<f64>() <= 10.0 + 1e-9);
        let remaining = megabytes
            .iter()
            .map(|_| self.bench.dice.below(50) as f64)
            .collect();
        self.answered(None, remaining)
    }

    fn conclude(&self, batch: i32) -> Operation<()> {
        self.answered(Some(Step::Concluded(batch)), ())
    }

    fn finish(&self, title: Title, ending: Ending) -> Operation<()> {
        self.note(Step::Finished(title, ending));
        self.answered(None, ())
    }
}

fn knobs(conditions: &Conditions) -> Knobs {
    Knobs {
        role: RoleKnobs {
            soft_memory_megabytes: 1.0,
            memory_wait_seconds: 0.01,
            usage_seconds: 0.5,
            logging_seconds: 0.5,
            target_cpu_percent: 70.0,
            maximum_cpu_percent: 90.0,
            parallel_batches: 2,
        },
        batch_bytes: 500.0,
        launch_seconds: 0.001,
        monitor_seconds: 1.0,
        liveness_seconds: 1.0,
        rate_seconds: 0.01,
        write_megabytes: 10.0,
        appliers: APPLIERS as i64,
        loaders: LOADERS as i64,
        row_limit: 1000,
        skyline: Skyline::FromRows,
        range_files: conditions.range_files,
        log_files: conditions.log_files,
        insertions: Insertions::Dumped,
    }
}

fn backup(dice: &Dice) -> Vec<BackupFile> {
    let file = |contents, begin, end, index| BackupFile {
        contents,
        name: format!("{contents:?}-{index}"),
        version: Version(begin),
        begin: Version(begin),
        end: Version(end),
        block_bytes: 64,
        bytes: dice.below(6) as i64 * 100,
        index,
        partition: -1,
    };
    let logs = (0..10).map(|index| {
        let begin = 1 + i64::from(index) * 20;
        file(Contents::Log, begin, begin + 20, index)
    });
    let rows = (10..16).map(|index| {
        let version = 1 + dice.below(190) as i64;
        file(Contents::Rows, version, version, index)
    });
    logs.chain(rows).collect()
}

struct Restored {
    squad: Squad,
    steps: Vec<Step>,
    failures: usize,
}

fn restored(seed: u64, conditions: Conditions) -> Restored {
    restored_from(seed, conditions, b"restore everything")
}

fn restored_from(seed: u64, conditions: Conditions, order: &'static [u8]) -> Restored {
    let dice = Dice::seeded(seed);
    let bench = Bench::new(&dice);
    let store = Store::new(&bench);
    store.set(TRIGGER, Bytes::from_static(b"now"));
    store.set(ORDER, Bytes::from_static(order));
    store.set(b"b", Bytes::from_static(b"stale"));
    store.set(b"z", Bytes::from_static(b"outside"));
    let squad = Squad {
        bench: bench.clone(),
        store,
        files: Rc::new(backup(&dice)),
        workers: (0..(LOADERS + APPLIERS) as u64)
            .map(|id| Uid([id, 9]))
            .collect(),
        conditions,
        messages: Rc::default(),
        journal: Rc::default(),
        controller: Rc::default(),
    };
    let knobs = knobs(&squad.conditions);
    let controller = Rc::new(Controller::new(squad.clone(), Uid([5, 5]), knobs));
    squad.controller.replace(Rc::downgrade(&controller));
    let serving = Actor::launch(controller.serve());
    assert_eq!(bench.finish(&serving), Ok(()));
    let steps = squad.journal.take();
    Restored {
        failures: bench.errors().len(),
        squad,
        steps,
    }
}

fn expected_files(squad: &Squad, contents: Contents) -> BTreeSet<Bytes> {
    squad
        .used_files()
        .filter(|file| file.contents == contents)
        .map(|file| Bytes::from(file.name.clone()))
        .collect()
}

fn loaded_files(steps: &[Step]) -> BTreeMap<Bytes, usize> {
    steps.iter().fold(BTreeMap::new(), |mut loaded, step| {
        if let Step::Loaded(_, name) = step {
            *loaded.entry(name.clone()).or_default() += 1;
        }
        loaded
    })
}

fn position(steps: &[Step], step: &Step) -> usize {
    let found: Vec<usize> = (0..steps.len())
        .filter(|index| steps[*index] == *step)
        .collect();
    assert_eq!(found.len(), 1, "{step:?} happens once");
    found[0]
}

#[test]
fn every_batch_is_applied_once_in_version_order() {
    (1..150).for_each(|seed| {
        let Restored {
            squad,
            steps,
            failures,
        } = restored(seed, Conditions::default());
        assert_eq!(failures, 0);
        let applied: Vec<i32> = steps
            .iter()
            .filter_map(|step| match step {
                Step::Applied(batch) => Some(*batch),
                _ => None,
            })
            .collect();
        assert_eq!(applied, (1..=applied.len() as i32).collect::<Vec<_>>());
        applied.iter().for_each(|batch| {
            let place = |step| position(&steps, &step);
            let applying = place(Step::Applying(*batch));
            let sent = [Cargo::Logs, Cargo::Rows].map(|cargo| place(Step::Sent(*batch, cargo)));
            assert!(sent.iter().all(|sent| *sent < applying));
            assert!(place(Step::Prepared(Title::Applier, *batch)) < sent[0]);
            assert!(place(Step::Concluded(*batch)) > place(Step::Applied(*batch)));
            assert!(*batch == 1 || place(Step::Applied(batch - 1)) < applying);
        });
        let loaded = loaded_files(&steps);
        let rows = expected_files(&squad, Contents::Rows);
        let logs = expected_files(&squad, Contents::Log);
        assert!(rows.iter().all(|name| loaded[name] == 1));
        assert!(logs.iter().all(|name| loaded[name] >= 1));
        assert_eq!(loaded.len(), rows.len() + logs.len());
    });
}

#[test]
fn a_finished_restore_leaves_only_its_completion_mark() {
    let Restored { squad, steps, .. } = restored(3, Conditions::default());
    let store = &squad.store;
    let left = [TRIGGER, ORDER, b"b"].map(|key| store.row(&Bytes::from_static(key)));
    assert_eq!(left, [None, None, None]);
    assert!(store.row(&Bytes::from_static(b"z")).is_some());
    let done = store.row(&Bytes::from_static(DONE)).expect("it is marked");
    assert_eq!(done.len(), 16);
    let endings: Vec<&Step> = steps.iter().rev().take(4).collect();
    assert_eq!(
        endings,
        [
            &Step::Finished(Title::Applier, Ending::Terminating),
            &Step::Finished(Title::Loader, Ending::Terminating),
            &Step::Finished(Title::Applier, Ending::Continuing),
            &Step::Finished(Title::Loader, Ending::Continuing),
        ]
    );
}

#[test]
fn a_failed_restore_is_reported_and_still_marked() {
    (1..20).for_each(|seed| {
        assert_refused(restored(
            seed,
            Conditions {
                weather: Weather::Outage,
                ..Conditions::default()
            },
        ));
    });
}

fn assert_refused(restored: Restored) -> Store {
    let Restored {
        squad,
        failures,
        steps,
    } = restored;
    let kind = c"FastRestoreControllerProcessRestoreRequestsFailed";
    assert_eq!((failures, squad.bench.events(kind).len()), (1, 1));
    assert!(squad.store.row(&Bytes::from_static(DONE)).is_some());
    let endings =
        [Title::Loader, Title::Applier].map(|title| Step::Finished(title, Ending::Terminating));
    assert_eq!(steps, endings);
    squad.store
}

#[test]
fn a_removed_prefix_is_refused_before_anything_is_cleared() {
    let store = assert_refused(restored(
        1,
        Conditions {
            removed: b"a",
            ..Conditions::default()
        },
    ));
    let left = [b"b", b"z"].map(|key| store.row(&Bytes::from_static(key)));
    let kept = [b"stale".as_slice(), b"outside"].map(|row| Some(Bytes::from_static(row)));
    assert_eq!(left, kept);
}

#[test]
fn a_refused_clear_is_reported_and_still_marked() {
    let store = assert_refused(restored(
        1,
        Conditions {
            added: vec![b'p'; 10_001].into(),
            ..Conditions::default()
        },
    ));
    assert!(store.row(&Bytes::from_static(b"b")).is_some());
}

#[test]
fn a_restore_without_a_target_is_reported_and_still_marked() {
    assert_refused(restored(
        1,
        Conditions {
            target: Version(0),
            ..Conditions::default()
        },
    ));
}

#[test]
fn an_unreadable_order_stops_the_controller() {
    let Restored { squad, steps, .. } = restored_from(1, Conditions::default(), DAMAGED);
    assert_eq!(squad.bench.events(c"FastRestoreControllerStart").len(), 1);
    assert_eq!(squad.store.row(&Bytes::from_static(DONE)), None);
    assert_eq!(steps, []);
}

#[test]
fn samples_for_an_unopened_batch_are_refused() {
    let Restored { squad, .. } = restored(1, Conditions::default());
    let knobs = knobs(&squad.conditions);
    let controller = Controller::new(squad, Uid([5, 6]), knobs);
    let refused = controller.sample(1, Uid([1, 3]), []);
    assert_eq!(refused, Err(Fault::INTERNAL));
}

#[test]
fn ignored_files_are_not_loaded() {
    let uses = [
        (FileUse::Ignored, FileUse::Used),
        (FileUse::Used, FileUse::Ignored),
        (FileUse::Ignored, FileUse::Ignored),
    ];
    uses.into_iter().for_each(|(range_files, log_files)| {
        (1..20).for_each(|seed| {
            let Restored {
                squad,
                steps,
                failures,
            } = restored(
                seed,
                Conditions {
                    range_files,
                    log_files,
                    ..Conditions::default()
                },
            );
            assert_eq!(failures, 0);
            let used: BTreeSet<Bytes> = [Contents::Rows, Contents::Log]
                .into_iter()
                .flat_map(|contents| expected_files(&squad, contents))
                .collect();
            let loaded: BTreeSet<Bytes> = loaded_files(&steps).into_keys().collect();
            assert_eq!(loaded, used);
        });
    });
}
