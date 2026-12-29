use std::rc::Rc;

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_log::storage::{Deadline, Storage};
use crustacean_native_redwood::{
    ground::Ground,
    store::{NativeStore, Pantry, Sizes},
};
use crustacean_redwood_pager::pager::Disposal as Parting;
use crustacean_redwood_tree::foundation::{Authentication, Mode, Wishes, World};
use crustacean_runtime::{
    host::{Host, Operation},
    promise::Promised,
};
use crustacean_storage::{
    batch::Journaling,
    checksum::Checksum,
    host::Volume,
    journal::Journal,
    memory::{LogEnding, MemoryStore, Settings},
    queue::DiskQueue,
    ring::{Disposal, Health, Paths, Tuning},
    snapshot::{Compression, Replacement},
    table::{Change, Limits, Order, Row, Scan},
};
use futures::{FutureExt, future::pending};

use super::deadline::{Limit, within};

const EXTENSION: &str = "fdq";
const REPLACEMENT_BYTES: i64 = 100_000;
const KEY_REFRESH: f64 = 60.0;
const PAGES: Checksum = Checksum::Crc32c;
const WISHES: Wishes = Wishes {
    mode: Some(Mode::Disabled),
    encoding: None,
    authentication: Authentication::Absent,
    world: World::Real,
};

pub trait Engine: Storage {
    fn opened(&self) -> Operation<()>;
    fn failure(&self) -> Operation<()>;
    fn close(&self, disposal: Disposal) -> Operation<()>;
    fn bytes(&self) -> i64;
    fn page(&self, range: &KeyRange, limits: Limits, order: Order) -> Operation<Scan>;
}

pub fn queue<V: Volume>(
    host: &V,
    stem: String,
    pages: Checksum,
    tuning: Tuning,
) -> Rc<DiskQueue<V>> {
    let extension = EXTENSION.to_owned();
    DiskQueue::new(host.clone(), Paths { stem, extension }, pages, tuning)
}

pub fn failure_of<V: Volume>(queue: &DiskQueue<V>) -> Operation<()> {
    let health = queue.health();
    async move {
        match health.await? {
            Health::Failed(fault) => Err(fault),
            Health::Retired => pending().await,
        }
    }
    .boxed_local()
}

fn in_time<H: Host>(host: &H, deadline: Deadline, commit: Operation<()>) -> Operation<()> {
    let limit = Limit {
        seconds: deadline.seconds,
        activity: deadline.activity,
    };
    within(host.clone(), limit, commit).boxed_local()
}

pub struct Memory<V: Volume> {
    host: V,
    store: Rc<MemoryStore<V>>,
    journal: Rc<DiskQueue<V>>,
}

impl<V: Volume> Memory<V> {
    pub fn open(host: V, stem: String, tuning: Tuning, memory_limit: i64) -> Self {
        let journal = queue(&host, stem, PAGES, tuning);
        let settings = Settings {
            memory_limit,
            replacement_bytes: REPLACEMENT_BYTES,
            refresh_interval: KEY_REFRESH,
            journaling: Journaling::On,
            replacement: Replacement::Settled,
            ending: LogEnding::Ragged,
            compression: Compression::Deltas,
        };
        let records = Journal::new(journal.clone(), None);
        Self {
            store: MemoryStore::open(host.clone(), records, settings),
            host,
            journal,
        }
    }

    fn recovered<T: 'static>(
        &self,
        read: impl FnOnce(&MemoryStore<V>) -> T + 'static,
    ) -> Operation<T> {
        let store = self.store.clone();
        async move {
            store.recovered().await?;
            Ok(read(&store))
        }
        .boxed_local()
    }
}

impl<V: Volume> Storage for Memory<V> {
    fn set(&self, key: &[u8], value: &[u8]) {
        self.store.change(Change::Set {
            key: Bytes::copy_from_slice(key),
            value: Bytes::copy_from_slice(value),
        });
    }

    fn clear(&self, range: &KeyRange) {
        self.store.change(Change::Clear(range.clone()));
    }

    fn commit(&self) -> Operation<()> {
        self.store.clone().commit().boxed_local()
    }

    fn commit_within(&self, deadline: Deadline) -> Operation<()> {
        in_time(&self.host, deadline, self.commit())
    }

    fn read(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        let key = Bytes::copy_from_slice(key);
        self.recovered(move |store| store.get(&key))
    }

    fn scan(&self, range: &KeyRange, limits: Limits) -> Operation<Vec<Row>> {
        let range = range.clone();
        self.recovered(move |store| store.scan(&range, limits, Order::Ascending).rows)
    }
}

impl<V: Volume> Engine for Memory<V> {
    fn opened(&self) -> Operation<()> {
        self.store.recovered().boxed_local()
    }

    fn failure(&self) -> Operation<()> {
        failure_of(&self.journal)
    }

    fn close(&self, disposal: Disposal) -> Operation<()> {
        self.store.close();
        self.journal.close(disposal);
        let stopped: Promised<()> = self.journal.stopped();
        stopped.boxed_local()
    }

    fn bytes(&self) -> i64 {
        self.journal.stored()
    }

    fn page(&self, range: &KeyRange, limits: Limits, order: Order) -> Operation<Scan> {
        let range = range.clone();
        self.recovered(move |store| store.scan(&range, limits, order))
    }
}

pub struct Redwood<G: Ground> {
    host: G,
    store: NativeStore<G>,
}

impl<G: Ground> Redwood<G> {
    pub fn open(host: G, path: String, pantry: Pantry, sizes: Sizes) -> Self {
        Self {
            store: NativeStore::open(host.clone(), path, pantry, sizes, WISHES),
            host,
        }
    }
}

impl<G: Ground> Storage for Redwood<G> {
    fn set(&self, key: &[u8], value: &[u8]) {
        self.store.set(key, value);
    }

    fn clear(&self, range: &KeyRange) {
        self.store.clear(range);
    }

    fn commit(&self) -> Operation<()> {
        self.store.commit()
    }

    fn commit_within(&self, deadline: Deadline) -> Operation<()> {
        in_time(&self.host, deadline, self.commit())
    }

    fn read(&self, key: &[u8]) -> Operation<Option<Bytes>> {
        self.store.read(key)
    }

    fn scan(&self, range: &KeyRange, limits: Limits) -> Operation<Vec<Row>> {
        self.store.scan(range, limits, Order::Ascending)
    }
}

impl<G: Ground> Engine for Redwood<G> {
    fn opened(&self) -> Operation<()> {
        self.store.opened()
    }

    fn failure(&self) -> Operation<()> {
        self.store.failure()
    }

    fn close(&self, disposal: Disposal) -> Operation<()> {
        self.store.close(match disposal {
            Disposal::Keep => Parting::Keep,
            Disposal::Delete => Parting::Delete,
        })
    }

    fn bytes(&self) -> i64 {
        self.store.bytes()
    }

    fn page(&self, range: &KeyRange, limits: Limits, order: Order) -> Operation<Scan> {
        self.store.page(range, limits, order)
    }
}
