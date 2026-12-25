use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    ops::Deref,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_core::error::ErrorCode;
use crustacean_runtime::{
    fault::Fault,
    host::{Hosted, Operation},
    promise::Promise,
};
use crustacean_shard_movement::{
    caches::{CacheKeeper, watch_caches},
    database::{Database, Dialect, Transaction},
    identity::Id,
    jobs::Job,
    keyspace::{CACHE_SERVERS, owned_by, owner_in},
    reasons::INCOMPATIBLE_RELEASE,
};

use crate::{
    clock::Clock,
    registry::FakeMover,
    trial::{Trial, finish, server},
};

const DISK_BROKEN: ErrorCode = ErrorCode(1510);
const UNEXPECTED: Fault = Fault::genuine(ErrorCode(4000));

struct Closet {
    mover: FakeMover,
    losses: RefCell<BTreeMap<Id, Promise<()>>>,
    opened: Cell<usize>,
}

#[derive(Clone)]
struct FakeKeeper(Rc<Closet>);

impl Deref for FakeKeeper {
    type Target = Closet;

    fn deref(&self) -> &Closet {
        &self.0
    }
}

impl FakeKeeper {
    fn new(trial: &Trial) -> Self {
        Self(Rc::new(Closet {
            mover: trial.mover.clone(),
            losses: RefCell::default(),
            opened: Cell::default(),
        }))
    }

    fn end(&self, cache: Id, outcome: Result<(), Fault>) {
        let promise = self.losses.borrow_mut().remove(&cache);
        promise.expect("the cache is watched").settle(outcome);
    }

    fn listed(&self) -> BTreeSet<Id> {
        let rows = self.mover.rows_under(CACHE_SERVERS);
        rows.iter()
            .map(|row| owner_in(CACHE_SERVERS, &row.key))
            .collect()
    }
}

impl Hosted for FakeKeeper {
    type Host = Clock;

    fn host(&self) -> &Clock {
        self.mover.host()
    }
}

impl CacheKeeper for FakeKeeper {
    type Database = FakeMover;
    type Cache = Id;

    fn database(&self) -> &FakeMover {
        &self.0.mover
    }

    fn cache(&self, listing: &Bytes) -> Result<Id, Fault> {
        self.opened.set(self.opened.get() + 1);
        let id = listing.first_chunk();
        id.map(Id::decoded)
            .ok_or(Fault::genuine(INCOMPATIBLE_RELEASE))
    }

    fn loss(&self, cache: &Id) -> Operation<()> {
        let promise = Promise::default();
        let promised = promise.promised();
        self.losses.borrow_mut().insert(*cache, promise);
        Box::pin(async move {
            let lost = promised.await;
            assert_ne!(lost, Err(UNEXPECTED), "a cache is lost in a known way");
            lost
        })
    }
}

fn register(trial: &Trial, number: u64) {
    let listing = Bytes::copy_from_slice(&server(number).encoded());
    list(trial, number, listing);
}

fn list(trial: &Trial, number: u64, listing: Bytes) {
    let mover = trial.mover.clone();
    let registered = Job::start(async move {
        let transaction = mover.begin(Dialect::Native);
        transaction.set(&owned_by(CACHE_SERVERS, server(number)), &listing);
        transaction.commit().await
    });
    finish(&trial.clock, &registered).expect("the cache is registered");
}

#[test]
fn lost_caches_are_struck_from_the_list() {
    let trial = Trial::begin(1);
    trial.clock.calm();
    register(&trial, 1);
    register(&trial, 2);
    let keeper = FakeKeeper::new(&trial);
    let watching = Job::start(watch_caches(keeper.clone()));
    trial.clock.run_for(20.0);
    assert_eq!(keeper.opened.get(), 2);
    register(&trial, 3);
    trial.clock.run_for(20.0);
    assert_eq!(keeper.opened.get(), 3);
    keeper.end(server(2), Ok(()));
    trial.clock.run_for(20.0);
    assert_eq!(keeper.listed(), BTreeSet::from([server(1), server(3)]));
    register(&trial, 2);
    trial.clock.run_for(20.0);
    assert_eq!(keeper.opened.get(), 4);
    assert!(watching.is_running());
    drop(watching);
}

#[test]
fn a_broken_watch_ends_the_watcher() {
    let trial = Trial::begin(2);
    trial.clock.calm();
    register(&trial, 1);
    let keeper = FakeKeeper::new(&trial);
    let watching = Job::start(watch_caches(keeper.clone()));
    trial.clock.run_for(20.0);
    keeper.end(server(1), Err(Fault::genuine(DISK_BROKEN)));
    let ended = finish(&trial.clock, &watching);
    assert_eq!(ended, Err(Fault::genuine(DISK_BROKEN)));
    assert_eq!(keeper.listed(), BTreeSet::from([server(1)]));
}

#[test]
fn a_failed_check_in_a_watch_ends_the_watcher() {
    let trial = Trial::begin(4);
    trial.clock.calm();
    register(&trial, 1);
    let keeper = FakeKeeper::new(&trial);
    let watching = Job::start(watch_caches(keeper.clone()));
    trial.clock.run_for(20.0);
    keeper.end(server(1), Err(UNEXPECTED));
    let ended = finish(&trial.clock, &watching);
    assert_eq!(ended, Err(Fault::INTERNAL));
}

#[test]
fn an_unreadable_listing_ends_the_watcher() {
    let trial = Trial::begin(3);
    trial.clock.calm();
    list(&trial, 1, Bytes::new());
    let keeper = FakeKeeper::new(&trial);
    let watching = Job::start(watch_caches(keeper.clone()));
    let ended = finish(&trial.clock, &watching);
    assert_eq!(ended, Err(Fault::genuine(INCOMPATIBLE_RELEASE)));
}
