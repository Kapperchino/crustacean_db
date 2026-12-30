use std::rc::Rc;

use bytes::Bytes;
use crustacean_core::{
    key::{KeyRange, successor},
    version::Version,
};
use crustacean_runtime::host::Host;
use crustacean_storage_server::{
    foresight::Effect,
    journal::Written,
    load::Load,
    sample::Weight,
    sample_update::{
        Before, Clearance, Restoration, SampledKey, SampledRange, note_clear, note_set,
    },
    window::Placement,
};

use crate::log::engine::Engine;

use super::{
    gauges::Gauges,
    ledger::{Count, Ledger},
    memory::{Memory, kept_bytes},
    rows::{self, Book, Flag},
};

const REMOVED_AT_ONCE: usize = 1000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    Set { key: Bytes, value: Bytes },
    Clear(KeyRange),
}

impl Change {
    fn payload(&self) -> usize {
        match self {
            Self::Set { key, value } => key.len() + value.len(),
            Self::Clear(range) => range.begin().len() + range.end().len(),
        }
    }

    pub fn begin(&self) -> &Bytes {
        match self {
            Self::Set { key, .. } => key,
            Self::Clear(range) => range.begin(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Destination {
    Journal(Version),
    Engine,
}

pub struct Vault<H> {
    pub host: H,
    pub memory: Memory<H>,
    pub gauges: Rc<Gauges>,
    pub ledger: Rc<Ledger<H>>,
    engine: Rc<dyn Engine>,
}

impl<H: Host> Vault<H> {
    pub fn new(
        host: H,
        memory: Memory<H>,
        gauges: Rc<Gauges>,
        ledger: Rc<Ledger<H>>,
        engine: Rc<dyn Engine>,
    ) -> Rc<Self> {
        Rc::new(Self {
            host,
            memory,
            gauges,
            ledger,
            engine,
        })
    }

    pub fn engine(&self) -> &Rc<dyn Engine> {
        &self.engine
    }

    pub fn put(self: &Rc<Self>, destination: Destination, change: &Change) -> Option<Written> {
        match destination {
            Destination::Journal(version) => Some(self.note(version, change)),
            Destination::Engine => {
                self.write(change);
                self.sample(destination, change);
                None
            }
        }
    }

    fn note(self: &Rc<Self>, version: Version, change: &Change) -> Written {
        self.memory.open(version);
        self.sample(Destination::Journal(version), change);
        match change {
            Change::Set { key, value } => self.memory.note_set(version, key, value),
            Change::Clear(range) => self.memory.note_clear(version, range),
        }
    }

    pub fn apply(self: &Rc<Self>, version: Version, effect: Effect) -> Option<Change> {
        let change = match effect {
            Effect::Nothing => None,
            Effect::Set { key, value } => Some(Change::Set { key, value }),
            Effect::Clear { widened, .. } => Some(Change::Clear(widened)),
        }?;
        let written = self.note(version, &change);
        let load = Load {
            written: kept_bytes(change.payload()) / 2,
            operations: 1,
            ..Load::default()
        };
        self.gauges.record(&self.host, change.begin(), load);
        if self.memory.apply(&written) == Placement::Splitting {
            self.ledger.count(Count::TreeClearSplits);
        }
        self.ledger.count(match change {
            Change::Set { .. } => Count::TreeSets,
            Change::Clear(_) => Count::TreeClears,
        });
        Some(change)
    }

    pub fn note_sample(self: &Rc<Self>, destination: Destination, change: &Change) {
        self.sample(destination, change);
    }

    fn sample(self: &Rc<Self>, destination: Destination, change: &Change) {
        match change {
            Change::Set { key, value } => note_set(&Sampled {
                vault: self,
                key,
                weight: self.gauges.weigh(key, value),
                destination,
            }),
            Change::Clear(range) => note_clear(&Cleared {
                vault: self.clone(),
                range: range.clone(),
                destination,
            }),
        }
    }

    fn erase_samples(self: &Rc<Self>, destination: Destination, range: &KeyRange) {
        let erased = Change::Clear(Book::Sample.within(range));
        self.put(destination, &erased);
        self.ledger.count(Count::KvSystemClearRanges);
    }

    pub fn mark(self: &Rc<Self>, book: Book, range: &KeyRange, here: Flag, beyond: Option<Flag>) {
        let journal = Destination::Journal(self.memory.latest());
        let marked = book.within(range);
        let flagged = |key: &Bytes, flag: Flag| Change::Set {
            key: key.clone(),
            value: Bytes::from_static(flag.text()),
        };
        self.put(journal, &Change::Clear(marked.clone()));
        self.ledger.count(Count::KvSystemClearRanges);
        self.put(journal, &flagged(marked.begin(), here));
        beyond.into_iter().for_each(|beyond| {
            self.put(journal, &flagged(marked.end(), beyond));
        });
    }

    pub fn write(&self, change: &Change) {
        match change {
            Change::Set { key, value } => self.write_row(key, value),
            Change::Clear(range) => self.clear(range),
        }
    }

    pub fn write_row(&self, key: &[u8], value: &[u8]) {
        self.engine.set(key, value);
        let bytes = (key.len() + value.len()) as i64;
        self.ledger.add(Count::KvCommitLogicalBytes, bytes);
    }

    fn clear(&self, range: &KeyRange) {
        self.engine.clear(range);
        self.ledger.count(Count::KvClearRanges);
        if *range.end() == successor(range.begin()) {
            self.ledger.count(Count::KvClearSingleKey);
        }
    }

    pub fn write_page(&self, version: Version) -> i64 {
        let journal = self.memory.journal();
        let page = journal.written(version);
        page.iter()
            .map(|written| {
                match written {
                    Written::Set { key, value } => self.write_row(key, value),
                    Written::Clear(range) => self.clear(range),
                }
                kept_bytes(written.payload())
            })
            .sum()
    }

    pub fn write_version(&self, version: Version) {
        self.write_row(rows::VERSION, &rows::number(version.0));
    }
}

struct Sampled<'a, H> {
    vault: &'a Rc<Vault<H>>,
    key: &'a Bytes,
    weight: Weight,
    destination: Destination,
}

impl<H: Host> SampledKey for Sampled<'_, H> {
    fn weigh(&self) -> Before {
        let sampled = self.weight.sampled();
        sampled.map_or(Before::Unsampled, Before::Sampled)
    }

    fn exchange(&self, size: Before) -> Before {
        self.vault.gauges.exchange(self.key, size)
    }

    fn restoration(&self) -> Restoration {
        self.vault.gauges.restoration()
    }

    fn note_clearance(&self) -> Clearance {
        let single = KeyRange::single(self.key.clone());
        self.vault.gauges.note_clearance(&single)
    }

    fn store(&self, size: i64) {
        let row = Change::Set {
            key: Book::Sample.row(self.key),
            value: Bytes::copy_from_slice(&rows::number(size)),
        };
        self.vault.put(self.destination, &row);
    }

    fn erase(&self) {
        let single = KeyRange::single(self.key.clone());
        self.vault.erase_samples(self.destination, &single);
    }

    fn notify(&self, delta: i64) {
        let change = Load {
            bytes: delta,
            ..Load::default()
        };
        self.vault.gauges.tell(self.key, change);
    }
}

struct Cleared<H> {
    vault: Rc<Vault<H>>,
    range: KeyRange,
    destination: Destination,
}

impl<H: Host> SampledRange for Cleared<H> {
    fn notify_watchers(&self) {
        let cleared = self.vault.gauges.bytes(&self.range);
        self.vault.ledger.add(Count::SampledBytesCleared, cleared);
        self.vault.gauges.tell_cleared(&self.range);
    }

    fn sampled_bytes(&self) -> i64 {
        self.vault.gauges.bytes(&self.range)
    }

    fn restoration(&self) -> Restoration {
        self.vault.gauges.restoration()
    }

    fn note_clearance(&self) -> Clearance {
        self.vault.gauges.note_clearance(&self.range)
    }

    fn forget(&self) {
        let mut removed = self.vault.gauges.forget(&self.range);
        if removed.release(REMOVED_AT_ONCE) == REMOVED_AT_ONCE {
            let host = self.vault.host.clone();
            self.vault.host.spawn(Box::pin(async move {
                let mut paused = Ok(());
                while paused.is_ok() && removed.release(REMOVED_AT_ONCE) == REMOVED_AT_ONCE {
                    let priority = host.priority();
                    paused = host.pause(0.0, priority).await;
                }
            }));
        }
    }

    fn erase(&self) {
        self.vault.erase_samples(self.destination, &self.range);
    }
}
