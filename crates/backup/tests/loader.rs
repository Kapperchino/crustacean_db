mod bench;

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
};

use bench::{
    Bench, Dice,
    history::{Rows, at, replayed, rolled},
    post::Postbox,
    store::Store,
};
use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    change::{Change, Decoded, Kind},
    database::Row,
    messages::Moment,
    restore::{
        asset::{Asset, Rebasing},
        loader::{
            Cargo, Consignment, Knobs, LoadRequest, Loader, LoaderLetter, Scrutiny, SendRequest,
            Shipping,
        },
        parsing::{Chunk, Container, Dated, File, Loading, Sample, Source},
        role::{Counters, Novelty, Reply, RoleKnobs, Surroundings, Tenure, Usage},
        routes::Routes,
    },
    uid::Uid,
};
use crustacean_core::{
    atomic::VALUE_SIZE_LIMIT, error::ErrorCode, key::KeyRange, version::Version,
};
use crustacean_runtime::{event::Event, fault::Fault, host::Operation, promise::Promise};
use futures::{FutureExt, TryFutureExt, future::try_join_all};

const BLOCK_BYTES: usize = 200;
const SEAL: u8 = 0x5a;
const RETRIED: &[u8] = b"retried";
const BROKEN_PROMISE: ErrorCode = ErrorCode(1100);
const LOOKUP_FAILED: ErrorCode = ErrorCode(1041);
const VERSIONS: i64 = 30;
const FIRST_VERSION: i64 = 222;

fn first_version(batch: i32) -> i64 {
    FIRST_VERSION + i64::from(batch) * VERSIONS
}

struct Ignored;

impl Counters for Ignored {
    fn add(&self, _counter: usize, _amount: i64) {}
}

type Received = BTreeMap<(Bytes, Uid), BTreeMap<i64, Vec<Dated>>>;

#[derive(Clone)]
struct Machine {
    bench: Bench,
    store: Store,
    files: Rc<RefCell<BTreeMap<Bytes, Bytes>>>,
    received: Rc<RefCell<Received>>,
    samples: Rc<RefCell<BTreeSet<Bytes>>>,
    sampling_failure: ErrorCode,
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
        [0, 1_000_000_000][self.bench.dice.below(2) as usize]
    }

    fn unique_id(&self) -> Uid {
        Uid([self.bench.dice.roll(), 0])
    }
}

impl Machine {
    fn stored<T: 'static>(&self, contents: T) -> Operation<T> {
        let outage = [1523, 1026, 1004, 1041][self.bench.dice.below(4) as usize];
        self.delivered(contents, ErrorCode(outage))
    }

    fn delivered<T: 'static>(&self, contents: T, outage: ErrorCode) -> Operation<T> {
        let is_down = self.bench.dice.one_in(8);
        let pause = self.bench.soon();
        async move {
            pause.await?;
            match is_down {
                true => Err(Fault::genuine(outage)),
                false => Ok(contents),
            }
        }
        .boxed_local()
    }
}

fn mask(text: &Bytes) -> Bytes {
    text.iter().map(|byte| byte ^ SEAL).collect()
}

impl Loading for Machine {
    type Opened = ();

    fn read(&self, asset: &Asset) -> Operation<Chunk<()>> {
        let (offset, length) = (asset.offset as usize, asset.length as usize);
        let contents = self.files.borrow()[&asset.name].slice(offset..offset + length);
        self.stored(Chunk {
            contents,
            path: asset.name.clone(),
            opened: (),
        })
    }

    fn read_rows(&self, asset: &Asset) -> Operation<Vec<Row>> {
        let (offset, length) = (asset.offset as usize, asset.length as usize);
        let contents = self.files.borrow()[&asset.name].slice(offset..offset + length);
        let rows = contents
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| {
                let split = line.iter().position(|byte| *byte == b'=').expect("a row");
                Row {
                    key: Bytes::copy_from_slice(&line[..split]),
                    value: Bytes::copy_from_slice(&line[split + 1..]),
                }
            })
            .collect();
        self.stored(rows)
    }

    fn unseal(&self, change: &Change) -> Operation<Change> {
        let decoded = Decoded::try_from(&mask(&change.second)).expect("the seal is whole");
        match change.first == RETRIED {
            true => self.delivered(decoded.change, LOOKUP_FAILED),
            false => self.bench.soon().map_ok(|()| decoded.change).boxed_local(),
        }
    }

    fn sampled_bytes(&self, key: &Bytes, bytes: i64) -> Option<i64> {
        assert!(bytes >= key.len() as i64);
        Some(bytes)
    }
}

impl Shipping for Machine {
    type Origin = Bytes;

    fn open(&self, container: &Container) -> Result<(), Fault> {
        match container.url.is_empty() {
            true => Ok(()),
            false => Err(Fault::genuine(LOOKUP_FAILED)),
        }
    }

    fn send_samples(&self, _batch: i32, samples: &[Sample]) -> Operation<()> {
        assert!(!samples.is_empty());
        let keys = samples.iter().map(|sample| sample.key.clone());
        self.samples.borrow_mut().extend(keys);
        self.delivered((), self.sampling_failure)
    }

    fn ship(&self, origin: &Bytes, consignment: Consignment) -> Operation<()> {
        let mut received = self.received.borrow_mut();
        consignment.parcels.into_iter().for_each(|parcel| {
            let messages = received
                .entry((origin.clone(), parcel.applier))
                .or_default();
            let repeated = messages.insert(consignment.index, parcel.changes);
            assert!(repeated.is_none());
        });
        self.bench.soon()
    }
}

fn knobs(dice: &Dice) -> Knobs {
    let few = || 1 + dice.below(5) as i64;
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
        message_bytes: 1.0 + dice.below(100) as f64,
        sample_bytes: 1 + dice.below(100) as i64,
        schedule_seconds: 0.01,
        sending_batches: few(),
        loading_files: few(),
        sending_files: few(),
        future_sends: few() - 1,
        loads_per_round: few(),
        scrutiny: Scrutiny::Strict,
    }
}

fn blocks(header: u32, records: impl Iterator<Item = Vec<u8>>) -> Vec<Vec<u8>> {
    let opened = || header.to_le_bytes().to_vec();
    records.fold(vec![opened()], |mut blocks, record| {
        let last = blocks.last_mut().expect("one block is open");
        match last.len() + record.len() <= BLOCK_BYTES {
            true => last.extend(record),
            false => blocks.push([opened(), record].concat()),
        }
        blocks
    })
}

fn contents(blocks: Vec<Vec<u8>>) -> Bytes {
    blocks
        .into_iter()
        .flat_map(|mut block| {
            block.resize(BLOCK_BYTES, 0xff);
            block
        })
        .collect()
}

fn sealed(dice: &Dice, change: &Change, header: &'static [u8]) -> Change {
    match dice.one_in(5) {
        true => Change {
            kind: Kind::SEALED,
            first: Bytes::from_static(header),
            second: mask(&Bytes::from(change)),
        },
        false => change.clone(),
    }
}

fn partitioned(dice: &Dice, history: &[Dated]) -> Bytes {
    let records = history.iter().map(|dated| {
        let text = Bytes::from(&sealed(dice, &dated.change, RETRIED));
        [
            dated.at.version.0.to_be_bytes().as_slice(),
            &dated.at.sub.to_be_bytes(),
            &(text.len() as i32).to_be_bytes(),
            &text,
        ]
        .concat()
    });
    contents(blocks(4110, records))
}

fn legacy(dice: &Dice, history: &[Dated]) -> Bytes {
    let versions: BTreeSet<Version> = history.iter().map(|dated| dated.at.version).collect();
    let records = versions.into_iter().flat_map(|version| {
        let list: Vec<u8> = history
            .iter()
            .filter(|dated| dated.at.version == version)
            .map(|dated| sealed(dice, &dated.change, b"header"))
            .flat_map(|change| {
                [
                    u32::from(change.kind.0).to_le_bytes().as_slice(),
                    &(change.first.len() as u32).to_le_bytes(),
                    &(change.second.len() as u32).to_le_bytes(),
                    &change.first,
                    &change.second,
                ]
                .concat()
            })
            .collect();
        let whole = [[0; 8].as_slice(), &(list.len() as u32).to_le_bytes(), &list].concat();
        whole
            .chunks(40)
            .zip(0_u32..)
            .map(|(value, part)| {
                let key = [
                    [1, 2, 9].as_slice(),
                    &version.0.to_be_bytes(),
                    &part.to_be_bytes(),
                ]
                .concat();
                [
                    (key.len() as u32).to_be_bytes().as_slice(),
                    &key,
                    &(value.len() as u32).to_be_bytes(),
                    value,
                ]
                .concat()
            })
            .collect::<Vec<_>>()
    });
    contents(blocks(2001, records))
}

fn pieces(dated: &Dated) -> Vec<Dated> {
    let change = &dated.change;
    let bounds = [b"".as_slice(), b"k10", b"k20", b"\xff"].map(Bytes::from_static);
    match change.kind {
        Kind::CLEAR_RANGE => bounds
            .windows(2)
            .map(|bound| Change {
                kind: Kind::CLEAR_RANGE,
                first: change.first.clone().max(bound[0].clone()),
                second: change.second.clone().min(bound[1].clone()),
            })
            .filter(|piece| piece.first < piece.second)
            .map(|change| Dated {
                at: dated.at,
                change,
            })
            .collect(),
        _ => vec![dated.clone()],
    }
}

fn ordered(mut changes: Vec<Dated>) -> Vec<Dated> {
    changes.retain(|Dated { change, .. }| {
        change.kind != Kind::CLEAR_RANGE || change.first < change.second
    });
    changes.sort_by_key(|dated| (dated.at, dated.change.first.clone()));
    changes
}

struct Plan {
    batch: i32,
    file: File,
}

fn asset(batch: i32, file: i32, name: &Bytes, length: usize) -> Asset {
    Asset {
        id: Uid::default(),
        begin: Version(first_version(batch)),
        end: Version(first_version(batch + 1)),
        range: KeyRange::everything(),
        file,
        partition: file,
        name: name.clone(),
        offset: 0,
        length: length as i64,
        rebasing: Rebasing::default(),
        batch,
    }
}

fn heard(promise: &Promise<Novelty>) -> Reply<Novelty> {
    let promise = promise.clone();
    Box::new(move |novelty| promise.settle(Ok(novelty)))
}

async fn restore(
    loader: Loader<Machine>,
    batch: i32,
    files: Vec<File>,
    routes: Routes,
    bench: Bench,
) -> Result<(), Fault> {
    let created = Promise::default();
    let answered = created.promised();
    loader.clone().initialize(batch, heard(&created)).await?;
    answered.await?;
    let loads: Vec<_> = files
        .iter()
        .flat_map(|file| (0..1 + bench.dice.below(2)).map(move |_| file))
        .map(|file| {
            let loaded = Promise::default();
            loader.request_load(LoadRequest {
                batch,
                file: file.clone(),
                origin: file.asset.name.clone(),
                reply: heard(&loaded),
            });
            loaded.promised()
        })
        .collect();
    try_join_all(loads).await?;
    for cargo in [Cargo::Logs, Cargo::Rows] {
        let sent = Promise::default();
        loader.request_send(SendRequest {
            batch,
            cargo,
            routes: routes.clone(),
            reply: heard(&sent),
        });
        assert_eq!(sent.promised().await, Ok(Novelty::New));
    }
    let finished = Promise::default();
    let answered = finished.promised();
    loader.finish_batch(batch, heard(&finished)).await?;
    answered.await.map(drop)
}

fn machine(bench: &Bench, sampling_failure: ErrorCode) -> Machine {
    Machine {
        bench: bench.clone(),
        store: Store::new(bench),
        files: Rc::default(),
        received: Rc::default(),
        samples: Rc::default(),
        sampling_failure,
    }
}

fn routes() -> Routes {
    Routes::from_iter([
        (Bytes::new(), Uid([1, 0])),
        (Bytes::from_static(b"k10"), Uid([2, 0])),
        (Bytes::from_static(b"k20"), Uid([3, 0])),
    ])
}

fn restored(seed: u64, sampling_failure: ErrorCode) -> Vec<Event> {
    let dice = Dice::seeded(seed);
    let bench = Bench::new(&dice);
    let machine = machine(&bench, sampling_failure);
    let routes = routes();
    let mut expected: Vec<Dated> = Vec::new();
    let mut plans = Vec::new();
    let mut versions = Vec::new();
    let batches = 1 + dice.below(3) as i32;
    (1..=batches).for_each(|batch| {
        let begin = first_version(batch);
        let history: Vec<(Moment, Change)> = (0..dice.below(40) as i64)
            .map(|index| (at(begin + index / 3, index as u32 % 3), rolled(&dice)))
            .collect();
        let is_partitioned = dice.one_in(2);
        let files = match is_partitioned {
            true => 1 + dice.below(3) as usize,
            false => 1,
        };
        (0..files).for_each(|file| {
            let share: Vec<Dated> = history
                .iter()
                .skip(file)
                .step_by(files)
                .map(|(at, change)| Dated {
                    at: *at,
                    change: change.clone(),
                })
                .collect();
            let name = Bytes::from(format!("log-{batch}-{file}"));
            let (source, stored) = match is_partitioned {
                true => (Source::PartitionedLog, partitioned(&dice, &share)),
                false => (Source::Log, legacy(&dice, &share)),
            };
            plans.push(Plan {
                batch,
                file: File {
                    source,
                    block_bytes: BLOCK_BYTES as i64,
                    container: Container::default(),
                    asset: asset(batch, file as i32, &name, stored.len()),
                },
            });
            machine.files.borrow_mut().insert(name, stored);
        });
        expected.extend(history.iter().flat_map(|(at, change)| {
            pieces(&Dated {
                at: *at,
                change: change.clone(),
            })
        }));
        if batch == 1 {
            let version = Version(begin + dice.below(VERSIONS as u64) as i64);
            let snapshot = replayed(
                &Rows::new(),
                &history
                    .iter()
                    .filter(|(at, _)| at.version <= version)
                    .cloned()
                    .collect::<Vec<_>>(),
                VALUE_SIZE_LIMIT,
            );
            expected.retain(|dated| dated.at.version > version);
            expected.extend(
                snapshot
                    .iter()
                    .filter(|(_, value)| !value.contains(&b'\n'))
                    .map(|(key, value)| Dated {
                        at: Moment {
                            version,
                            sub: i32::MAX as u32,
                        },
                        change: Change {
                            kind: Kind::SET,
                            first: key.clone(),
                            second: value.clone(),
                        },
                    }),
            );
            let lines = [(b"k00".as_slice(), b"".as_slice())]
                .into_iter()
                .chain(
                    snapshot
                        .iter()
                        .filter(|(_, value)| !value.contains(&b'\n'))
                        .map(|(key, value)| (key.as_ref(), value.as_ref())),
                )
                .chain([(b"k99".as_slice(), b"".as_slice())])
                .map(|(key, value)| [key, b"=", value, b"\n"].concat())
                .collect::<Vec<_>>()
                .concat();
            let name = Bytes::from_static(b"rows");
            plans.push(Plan {
                batch,
                file: File {
                    source: Source::Rows { version },
                    block_bytes: lines.len() as i64,
                    container: Container::default(),
                    asset: asset(batch, 9, &name, lines.len()),
                },
            });
            machine.files.borrow_mut().insert(name, lines.into());
            versions = vec![(KeyRange::everything(), version)];
        }
    });
    let loader = Loader::new(machine.clone(), Uid([9, 9]), knobs(&dice));
    let postbox = Postbox::default();
    let serving = Actor::launch(loader.clone().serve(postbox.clone()));
    let configured = Promise::default();
    postbox.post(LoaderLetter::Configure(versions, heard(&configured)));
    assert_eq!(configured.promised().outcome(), Some(Ok(Novelty::New)));
    let restored: Vec<Actor<()>> = (1..=batches)
        .map(|batch| {
            let files = plans
                .iter()
                .filter(|plan| plan.batch == batch)
                .map(|plan| plan.file.clone())
                .collect();
            let restored = restore(loader.clone(), batch, files, routes.clone(), bench.clone());
            Actor::launch(restored)
        })
        .collect();
    let all = Actor::launch(async move { try_join_all(restored).await.map(drop) });
    assert_eq!(bench.finish(&all), Ok(()), "seed {seed}");
    assert!(serving.outcome().is_none(), "seed {seed}");
    let left = Promise::default();
    postbox.post(LoaderLetter::Finish(Tenure::Ends, heard(&left)));
    assert_eq!(bench.finish(&serving), Ok(()), "seed {seed}");
    assert_eq!(left.promised().outcome(), Some(Ok(Novelty::New)));
    assert_eq!(bench.events(c"FastRestoreLoaderCoreExitRole").len(), 1);
    let delivered: Vec<Dated> = machine
        .received
        .borrow()
        .iter()
        .flat_map(|((_, applier), messages)| {
            assert!(messages.keys().copied().eq(1..=messages.len() as i64));
            let changes: Vec<Dated> = messages.values().flatten().cloned().collect();
            assert!(changes.is_sorted_by_key(|dated| dated.at));
            changes.iter().for_each(|dated| {
                assert_eq!(routes.applier_of(&dated.change.first), *applier);
            });
            changes
        })
        .collect();
    let sampled = machine.samples.borrow();
    assert!(delivered.iter().all(|dated| {
        dated.change.kind == Kind::CLEAR_RANGE || sampled.contains(&dated.change.first)
    }));
    let (delivered, expected) = (ordered(delivered), ordered(expected));
    let differing = delivered
        .iter()
        .zip(&expected)
        .find(|(one, other)| one != other);
    assert_eq!(differing, None, "seed {seed}");
    assert_eq!(delivered.len(), expected.len(), "seed {seed}");
    bench.errors()
}

#[test]
fn every_logged_change_reaches_its_applier_once_and_in_order() {
    (1..=2_000).for_each(|seed| {
        let errors = restored(seed, BROKEN_PROMISE);
        assert!(errors.is_empty(), "seed {seed}: {errors:?}");
    });
}

#[test]
fn an_unexpected_sampling_failure_is_an_error_and_the_restore_continues() {
    let errors: Vec<Event> = (1..=200)
        .flat_map(|seed| restored(seed, LOOKUP_FAILED))
        .collect();
    let expected = c"FastRestoreLoaderPhaseLoadFileSendSamplesUnexpectedError";
    assert!(!errors.is_empty());
    assert!(errors.iter().all(|event| event.kind == expected));
}

async fn abandon(loader: Loader<Machine>, file: File, bench: Bench) -> Result<(), Fault> {
    let ignored = || heard(&Promise::default());
    loader.clone().initialize(1, ignored()).await?;
    loader.clone().initialize(2, ignored()).await?;
    let loaded = Promise::default();
    loader.request_load(LoadRequest {
        batch: 2,
        origin: file.asset.name.clone(),
        file,
        reply: heard(&loaded),
    });
    loaded.promised().await?;
    loader.request_send(SendRequest {
        batch: 2,
        cargo: Cargo::Logs,
        routes: routes(),
        reply: ignored(),
    });
    let sending = c"FastRestoreSendMutationsProcessLogRequest";
    while bench.events(sending).is_empty() {
        bench.soon().await?;
    }
    bench.soon().await?;
    loader.clone().finish_batch(1, ignored()).await?;
    loader.clone().finish_batch(2, ignored()).await
}

#[test]
fn an_abandoned_turn_fails_the_loader() {
    (1..=100).for_each(|seed| {
        let dice = Dice::seeded(seed);
        let bench = Bench::new(&dice);
        let machine = machine(&bench, BROKEN_PROMISE);
        let name = Bytes::from_static(b"log");
        let share = [Dated {
            at: at(first_version(2), 0),
            change: rolled(&dice),
        }];
        let stored = partitioned(&dice, &share);
        let file = File {
            source: Source::PartitionedLog,
            block_bytes: BLOCK_BYTES as i64,
            container: Container::default(),
            asset: asset(2, 0, &name, stored.len()),
        };
        machine.files.borrow_mut().insert(name, stored);
        let patient = Knobs {
            future_sends: 0,
            ..knobs(&dice)
        };
        let loader = Loader::new(machine, Uid([9, 9]), patient);
        let dispatching = Actor::launch(loader.clone().dispatch());
        let abandoned = Actor::launch(abandon(loader, file, bench.clone()));
        assert_eq!(bench.finish(&abandoned), Ok(()), "seed {seed}");
        let broken = Fault::genuine(BROKEN_PROMISE);
        assert_eq!(bench.finish(&dispatching), Err(broken), "seed {seed}");
        let warnings = bench.events(c"FastRestoreLoaderHasPendingSendLoadParamRequests");
        assert_eq!(warnings.len(), 1);
    });
}

#[test]
fn an_unopened_container_ends_the_loader_with_an_error() {
    let bench = Bench::new(&Dice::seeded(1));
    let machine = machine(&bench, BROKEN_PROMISE);
    let loader = Loader::new(machine, Uid([9, 9]), knobs(&bench.dice));
    let postbox = Postbox::default();
    let name = Bytes::from_static(b"log");
    postbox.post(LoaderLetter::Load(Ok(LoadRequest {
        batch: 1,
        file: File {
            source: Source::Log,
            block_bytes: BLOCK_BYTES as i64,
            container: Container {
                url: Bytes::from_static(b"nowhere"),
                ..Container::default()
            },
            asset: asset(1, 0, &name, 0),
        },
        origin: name,
        reply: Box::new(|_| panic!("nothing was loaded")),
    })));
    let serving = Actor::launch(loader.serve(postbox));
    assert_eq!(bench.finish(&serving), Ok(()));
    assert_eq!(bench.events(c"FastRestoreLoaderError").len(), 1);
    assert!(bench.events(c"FastRestoreLoaderCoreExitRole").is_empty());
}
