mod bench;

use std::{cell::RefCell, rc::Rc};

use bench::{
    Bench, Dice,
    history::{Rows, at, key, replayed, rolled, shuffled, value},
    post::Postbox,
    store::Store,
};
use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    change::{Change, Kind},
    messages::Moment,
    restore::{
        applier::{
            Applier, ApplierLetter, Contents, Delivered, Knobs, Persistence, Rate, Shipment,
        },
        asset::{Asset, Rebasing},
        role::{Counters, Novelty, Reply, RoleKnobs, Surroundings, Tenure, Usage},
    },
    uid::Uid,
};
use crustacean_core::{error::ErrorCode, key::KeyRange, version::Version};
use crustacean_runtime::fault::Fault;
use futures::future::try_join_all;

const VERSIONS: i64 = 20;

struct Ignored;

impl Counters for Ignored {
    fn add(&self, _counter: usize, _amount: i64) {}
}

#[derive(Clone)]
struct Machine {
    bench: Bench,
    store: Store,
    memory: i64,
}

impl Surroundings for Machine {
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
        self.memory
    }

    fn unique_id(&self) -> Uid {
        Uid([self.bench.dice.roll(), self.bench.dice.roll()])
    }
}

fn knobs(dice: &Dice) -> Knobs {
    Knobs {
        role: RoleKnobs {
            soft_memory_megabytes: 1.0,
            memory_wait_seconds: 0.01,
            usage_seconds: 0.5,
            logging_seconds: 0.5,
            target_cpu_percent: 70.0,
            maximum_cpu_percent: 90.0,
            parallel_batches: 5,
        },
        transaction_bytes: 1.0 + dice.below(200) as f64,
        transaction_clears: 100.0,
        transaction_retries: 10,
        transaction_delay_seconds: dice.below(2) as f64 / 100.0,
        fetched_keys: 1 + dice.below(8) as i64,
        initial_write_megabytes: 1e-6 + dice.below(300) as f64 / 1e6,
        atomic_weight: 1 + dice.below(5) as i64,
        traced_requests: 1 + dice.below(4) as i64,
        longest_value: dice.below(8) as i64,
        persistence: Persistence::Stored,
    }
}

type Heard = Rc<RefCell<Vec<Novelty>>>;

fn listener(heard: &Heard) -> Reply<Novelty> {
    let heard = heard.clone();
    Box::new(move |novelty| heard.borrow_mut().push(novelty))
}

fn asset(batch: i32, file: i32) -> Asset {
    Asset {
        id: Uid::default(),
        begin: Version(i64::from(batch) * VERSIONS),
        end: Version(i64::from(batch + 1) * VERSIONS),
        range: KeyRange::everything(),
        file,
        partition: file,
        name: format!("log-{file}").into(),
        offset: 0,
        length: 1,
        rebasing: Rebasing::default(),
        batch,
    }
}

fn shipments(dice: &Dice, batch: i32, history: &[(Moment, Change)]) -> Vec<Shipment> {
    let files = 1 + dice.below(3) as usize;
    (0..files)
        .flat_map(|file| {
            let changes: Vec<Delivered> = history
                .iter()
                .skip(file)
                .step_by(files)
                .map(|(at, change)| Delivered {
                    at: *at,
                    change: change.clone(),
                    bytes: (14 + change.first.len() + change.second.len()) as i64,
                })
                .collect();
            let size = 1 + dice.below(5) as usize;
            let asset = asset(batch, file as i32);
            let repeats = 1 + usize::from(dice.one_in(4));
            changes
                .chunks(size)
                .zip(1..)
                .flat_map(|(changes, index)| {
                    let shipment = || Shipment {
                        batch,
                        asset: asset.clone(),
                        index,
                        changes: changes.to_vec(),
                        contents: Contents::Logged,
                    };
                    (0..repeats).map(|_| shipment()).collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

async fn restore(
    applier: Applier<Machine>,
    batch: i32,
    history: Vec<(Moment, Change)>,
    bench: Bench,
) -> Result<(), Fault> {
    let heard = Heard::default();
    let dice = &bench.dice;
    applier.clone().initialize(batch, listener(&heard)).await?;
    bench.soon().await?;
    let sent: Vec<Actor<()>> = shuffled(dice, shipments(dice, batch, &history))
        .into_iter()
        .map(|shipment| Actor::launch(applier.clone().receive(shipment, listener(&heard))))
        .collect();
    try_join_all(sent).await?;
    heard.borrow_mut().clear();
    let writes: Vec<Actor<()>> = (0..1 + dice.below(2))
        .map(|_| Actor::launch(applier.clone().write(batch, listener(&heard))))
        .collect();
    applier.adjust_rate(
        batch,
        0.001,
        Box::new(|remaining| assert!(remaining >= 0.0)),
    )?;
    try_join_all(writes).await?;
    let applied = heard
        .borrow()
        .iter()
        .filter(|novelty| **novelty == Novelty::New)
        .count();
    assert_eq!(applied, 1);
    Ok(())
}

#[test]
fn every_change_is_applied_once_and_in_order() {
    (1..=2_000).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let bench = Bench::new(&dice);
        let store = Store::new(&bench);
        let rows: Rows = (0..dice.below(20))
            .map(|_| (key(&dice), value(&dice)))
            .collect();
        store.fill(&rows);
        let machine = Machine {
            bench: bench.clone(),
            store: store.clone(),
            memory: [0, 1_000_000_000][dice.below(2) as usize],
        };
        let knobs = knobs(&dice);
        let applier = Applier::new(machine, Uid([1, 2]), knobs);
        let postbox = Postbox::default();
        let serving = Actor::launch(applier.clone().serve(postbox.clone()));
        let batches = 1 + dice.below(4) as i32;
        let histories: Vec<Vec<(Moment, Change)>> = (1..=batches)
            .map(|batch| {
                (0..dice.below(30) as i64)
                    .map(|index| {
                        let version = i64::from(batch) * VERSIONS + index / 3;
                        (at(version, index as u32 % 3), rolled(&dice))
                    })
                    .collect()
            })
            .collect();
        let restored: Vec<Actor<()>> = histories
            .iter()
            .zip(1..)
            .map(|(history, batch)| {
                let history = history.clone();
                Actor::launch(restore(applier.clone(), batch, history, bench.clone()))
            })
            .collect();
        let all = Actor::launch(async move { try_join_all(restored).await.map(drop) });
        assert_eq!(bench.finish(&all), Ok(()), "seed {seed}");
        let expected = histories.iter().fold(rows, |rows, history| {
            replayed(&rows, history, knobs.longest_value as usize)
        });
        assert_eq!(store.rows(), expected, "seed {seed}");
        assert!(bench.errors().is_empty());
        assert!(serving.outcome().is_none());
        postbox.post(ApplierLetter::Finish(Tenure::Ends, Box::new(|_| {})));
        assert_eq!(bench.finish(&serving), Ok(()), "seed {seed}");
        assert_eq!(bench.events(c"RestoreApplierCoreExitRole").len(), 1);
    });
}

struct Trial {
    bench: Bench,
    store: Store,
    applier: Applier<Machine>,
}

fn trial(seed: u64, persistence: Persistence) -> Trial {
    let dice = Dice::seeded(seed);
    let bench = Bench::new(&dice);
    let store = Store::new(&bench);
    let machine = Machine {
        bench: bench.clone(),
        store: store.clone(),
        memory: 0,
    };
    let knobs = Knobs {
        persistence,
        ..knobs(&dice)
    };
    Trial {
        applier: Applier::new(machine, Uid([1, 2]), knobs),
        bench,
        store,
    }
}

fn history(bench: &Bench) -> Vec<(Moment, Change)> {
    let first = [
        Change::clearing(&KeyRange::covering(key(&bench.dice), [key(&bench.dice)])),
        Change {
            kind: Kind(2),
            first: Bytes::from_static(b"counter"),
            second: Bytes::from_static(b"1"),
        },
    ];
    let others = (0..20).map(|_| rolled(&bench.dice));
    first
        .into_iter()
        .chain(others)
        .zip(0..)
        .map(|(change, index)| (at(VERSIONS + index / 3, index as u32 % 3), change))
        .collect()
}

#[test]
fn a_dry_run_leaves_the_database_alone() {
    (1..=200).for_each(|seed| {
        let Trial {
            bench,
            store,
            applier,
        } = trial(seed, Persistence::Skipped);
        bench.leave_simulation();
        let rows: Rows = (0..10)
            .map(|_| (key(&bench.dice), value(&bench.dice)))
            .collect();
        store.fill(&rows);
        let restored = restore(applier, 1, history(&bench), bench.clone());
        assert_eq!(bench.finish(&Actor::launch(restored)), Ok(()));
        assert_eq!(store.rows(), rows);
        [
            c"FastRestoreApplierClearRangeMutationsNotWriteDB",
            c"FastRestoreApplierGetAndComputeStagingKeysStartNotUseDB",
            c"FastRestoreApplierPhaseApplyStagingKeysBatchSkipped",
        ]
        .into_iter()
        .for_each(|skipped| assert!(!bench.events(skipped).is_empty(), "{skipped:?}"));
    });
}

#[test]
fn a_dry_run_is_refused_in_simulation() {
    let Trial { bench, applier, .. } = trial(1, Persistence::Skipped);
    let restored = Actor::launch(restore(applier, 1, history(&bench), bench.clone()));
    assert_eq!(bench.finish(&restored), Err(Fault::INTERNAL));
}

#[test]
fn a_refused_write_fails_the_restore() {
    let Trial {
        bench,
        store,
        applier,
    } = trial(1, Persistence::Stored);
    let change = Change {
        kind: Kind::SET,
        first: vec![b'k'; 10_001].into(),
        second: Bytes::new(),
    };
    let history = vec![(at(VERSIONS, 0), change)];
    let restored = Actor::launch(restore(applier, 1, history, bench.clone()));
    let refusal = Fault::genuine(ErrorCode::KEY_TOO_LARGE);
    assert_eq!(bench.finish(&restored), Err(refusal));
    assert!(store.rows().is_empty());
}

#[test]
fn a_rate_for_an_unopened_batch_is_refused() {
    let Trial { bench, applier, .. } = trial(1, Persistence::Stored);
    let postbox = Postbox::default();
    postbox.post(ApplierLetter::Rate(Rate {
        batch: 1,
        megabytes: 1.0,
        reply: Box::new(|_| panic!("no rate is known")),
    }));
    let serving = Actor::launch(applier.serve(postbox));
    assert_eq!(bench.finish(&serving), Ok(()));
    let failures = bench.events(c"FastRestoreApplierError");
    assert_eq!((failures.len(), bench.errors().len()), (1, 1));
    let requests = bench.events(c"FastRestoreApplierUpdateRateRequest");
    assert_eq!(requests.len(), 1);
}
