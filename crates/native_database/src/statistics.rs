use std::{
    cell::{Cell, RefCell},
    iter::repeat_with,
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{Dialect, Isolation, Privilege, Rows, Selection, Transaction};
use crustacean_core::key::KeyRange;
use crustacean_native_client::{
    admission::Operation as Code,
    profiling::{Chunk, Lot, Profiling, Report, Slicing, Terms, upload},
    settings::Setting,
};
use crustacean_native_network::station::Native;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Hosted, Operation},
    priority::Priority,
};
use futures::{FutureExt, TryFutureExt};

use crate::{
    chronicle::Outbox,
    database::{Acquaintance, NativeDatabase},
    transaction::NativeTransaction,
    tuning::Tuning,
};

const SAMPLE_RATE: &[u8] = b"config/fdb_client_info/client_txn_sample_rate";
const SIZE_LIMIT: &[u8] = b"config/fdb_client_info/client_txn_size_limit";
const USUAL_LIMIT: i64 = -1;
const SAMPLES: &[u8] = b"\xff\x02/fdbClientInfo/client_latency/";
const TOTAL: &[u8] = b"\xff\x02/fdbClientInfo/client_latency_counter/";
const ID_LETTERS: usize = 16;
const LETTERS: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Habits {
    pub probability: f64,
    pub most_kept: i64,
    pub rest: f64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Statistics {
    #[default]
    Unwanted,
    Sampled(Habits),
}

impl Habits {
    pub const USUAL: Self = Self {
        probability: -1.0,
        most_kept: i64::MAX,
        rest: 10.0,
    };

    fn draw(&self, database: &NativeDatabase) -> Lot {
        let rate = match database.settings().find(SAMPLE_RATE) {
            Some(Setting::Double(rate)) if rate.is_finite() => rate,
            _ => self.probability,
        };
        match database.host().uniform() < rate {
            true => Lot::Won,
            false => Lot::Lost,
        }
    }

    fn most_kept(&self, database: &NativeDatabase) -> i64 {
        match database.settings().find(SIZE_LIMIT) {
            Some(Setting::Integer(limit)) if limit != USUAL_LIMIT => limit,
            _ => self.most_kept,
        }
    }
}

impl Statistics {
    pub fn sample(&self, database: &NativeDatabase) -> Option<Outbox> {
        match self {
            Self::Unwanted => None,
            Self::Sampled(habits) => {
                (habits.draw(database) == Lot::Won).then(|| database.outbox().clone())
            }
        }
    }

    pub fn publish(&self, database: &NativeDatabase) -> Option<Operation<()>> {
        match *self {
            Self::Unwanted => None,
            Self::Sampled(habits) => {
                let tuning = *database.tuning();
                let clerk = Clerk(Rc::new(Bureau {
                    tuning,
                    host: database.host().clone(),
                    database: database.acquaintance(),
                    habits,
                    outbox: database.outbox().clone(),
                    transaction: RefCell::default(),
                    total: Cell::default(),
                    oldest: RefCell::default(),
                }));
                let terms = Terms {
                    prefix: Bytes::from_static(SAMPLES),
                    least_capacity: tuning.limits.value + tuning.limits.key,
                    most_read: tuning.transaction_size,
                };
                Some(upload(clerk, terms).boxed_local())
            }
        }
    }
}

struct Bureau {
    tuning: Tuning,
    host: Native,
    database: Acquaintance,
    habits: Habits,
    outbox: Outbox,
    transaction: RefCell<Option<NativeTransaction>>,
    total: Cell<Option<i64>>,
    oldest: RefCell<Vec<(Bytes, i64)>>,
}

#[derive(Clone)]
struct Clerk(Rc<Bureau>);

impl Hosted for Clerk {
    type Host = Native;

    fn host(&self) -> &Native {
        &self.0.host
    }
}

impl Clerk {
    fn work<T: 'static>(
        &self,
        ask: impl FnOnce(&NativeTransaction) -> Operation<T>,
    ) -> Operation<T> {
        let transaction = self.0.transaction.borrow().clone();
        let asked = transaction.as_ref().map(ask);
        async move {
            let _transaction = transaction;
            asked.ok_or(Fault::CANCELLED)?.await
        }
        .boxed_local()
    }

    fn change(&self, change: impl FnOnce(&NativeTransaction) -> Result<(), Fault>) {
        let transaction = self.0.transaction.borrow();
        let changed = transaction.as_ref().map_or(Ok(()), change);
        changed.unwrap_or_else(|fault| {
            self.report(
                Event::new(Severity::Alarm, c"ClientTrInfoErrorChange")
                    .unnamed()
                    .because(fault),
            );
        });
    }
}

impl Profiling for Clerk {
    fn refresh(&self) -> Operation<()> {
        self.0.transaction.take();
        let clerk = self.clone();
        async move {
            clerk.pause(0.0, Priority::DEFAULT_DELAY).await?;
            let database = clerk.0.database.meet().ok_or(Fault::CANCELLED)?;
            let transaction = NativeTransaction::begin(&database, Dialect::Native);
            clerk.0.transaction.replace(Some(transaction));
            Ok(())
        }
        .boxed_local()
    }

    fn rest(&self) -> f64 {
        self.0.habits.rest
    }

    fn reports(&self) -> Vec<Report> {
        self.0.outbox.take()
    }

    fn slicing(&self) -> Slicing {
        let last = LETTERS.len() as i64;
        let letter = || LETTERS[self.between(0..last) as usize];
        Slicing {
            bytes: self.0.tuning.limits.value,
            id: repeat_with(letter).take(ID_LETTERS).collect(),
        }
    }

    fn capacity(&self) -> usize {
        self.0.tuning.transaction_size as usize / 5 * 4
    }

    fn forget_reports(&self) {}

    fn configured(&self) -> Operation<()> {
        let database = self.0.database.meet();
        async move {
            let database = database.ok_or(Fault::CANCELLED)?;
            database.settings_known().await
        }
        .boxed_local()
    }

    fn lot(&self) -> Lot {
        let database = self.0.database.meet();
        database.map_or(Lot::Lost, |database| self.0.habits.draw(&database))
    }

    fn most_kept(&self) -> i64 {
        let database = self.0.database.meet();
        database.map_or(self.0.habits.most_kept, |database| {
            self.0.habits.most_kept(&database)
        })
    }

    fn begin(&self) {
        self.change(|transaction| {
            transaction.reset()?;
            transaction.claim(Privilege::SystemKeys)?;
            transaction.claim(Privilege::LockAware)
        });
    }

    fn put(&self, chunk: &Chunk) {
        self.change(|transaction| {
            transaction.change(Code::SetVersionstampedKey, &chunk.key, &chunk.value)
        });
    }

    fn count(&self, bytes: i64) {
        self.change(|transaction| transaction.add(TOTAL, bytes));
    }

    fn commit(&self) -> Operation<()> {
        self.work(NativeTransaction::commit)
    }

    fn recover(&self, fault: Fault) -> Operation<()> {
        self.work(|transaction| transaction.recover(fault))
    }

    fn lament(&self, fault: Fault, bytes: usize) {
        let failed = Event::new(Severity::Alarm, c"ClientTrInfoErrorCommit").unnamed();
        self.report(failed.because(fault).detail(c"TxBytes", bytes));
    }

    fn give_up(&self, fault: Fault) {
        let failed = Event::new(Severity::Alarm, c"UnableToWriteClientStatus").unnamed();
        self.report(failed.because(fault));
    }

    fn announce_trim(&self) {
        self.report(Event::info(c"DelExcessClntTxnEntriesCalled").unnamed());
    }

    fn read_total(&self) -> Operation<()> {
        let bureau = self.0.clone();
        let read = self.work(|transaction| transaction.glance(TOTAL));
        async move {
            let total = read.await?;
            let total =
                total.and_then(|total| Some(i64::from_le_bytes(total[..].try_into().ok()?)));
            if total.is_none() {
                bureau
                    .host
                    .report(Event::info(c"NumClntTxnEntriesNotFound").unnamed());
            }
            bureau.total.set(total);
            Ok(())
        }
        .boxed_local()
    }

    fn total(&self) -> Option<i64> {
        self.0.total.get()
    }

    fn read_oldest(&self, bytes: i64) -> Operation<()> {
        let samples = KeyRange::starting_with(Bytes::from_static(SAMPLES));
        let selection = Selection {
            bytes: Some(bytes as i32),
            isolation: Isolation::Serializable,
            ..Selection::from(&samples)
        };
        let bureau = self.0.clone();
        self.work(|transaction| transaction.select(&selection))
            .map_ok(move |found| {
                let (Rows::Complete(rows) | Rows::Limited(rows)) = found;
                let sized = rows.into_iter().map(|row| {
                    let bytes = (row.key.len() + row.value.len()) as i64;
                    (row.key, bytes)
                });
                bureau.oldest.replace(sized.collect());
            })
            .boxed_local()
    }

    fn oldest(&self) -> Vec<i64> {
        let oldest = self.0.oldest.borrow();
        oldest.iter().map(|(_, bytes)| *bytes).collect()
    }

    fn clear_oldest(&self, rows: usize, bytes: i64) {
        let oldest = self.0.oldest.borrow();
        let ends = oldest.first().zip(oldest[..rows].last());
        ends.into_iter().for_each(|((first, _), (last, _))| {
            let end = KeyRange::starting_with(last.clone()).end().clone();
            self.change(|transaction| {
                transaction.clear(&KeyRange::new(first.clone(), end).map_err(Fault::genuine)?)
            });
        });
        let deleting = Event::info(c"DeletingExcessCntTxnEntries").unnamed();
        self.report(deleting.detail(c"BytesToBeDeleted", bytes));
    }
}
