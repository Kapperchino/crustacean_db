mod bench;

use std::{cell::RefCell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::{
    actor::Actor,
    database::{Transaction, transact},
    file::{
        back_range::{self, RangeOrder},
        decoding::{SealedBlock, Unsealer},
        depot::{
            ACCESS, Account, Archive, Block, Completion, Configuration, Depot, Depth, Encryption,
            Keeper, Knobs, Manifest, Order, RangeFileName, Restorable, Shop, Source, Tenancy,
            Tenants, Wanted, Workers,
        },
        encrypted::{CipherKeys, Frame, Freshness, Sealed, VECTOR_BYTES, Vault},
        records::{BACKUP_AGENT, BackupRecords, Claim, Standing, claim_of},
        submission::{Founded, Place},
    },
    services::LogFile,
    task_bucket::{
        milestone::Milestones,
        task::Priority,
        workshop::{Craft, Tally, TransactionOf, Workshop},
    },
    uid::Uid,
};
use crustacean_core::{key::KeyRange, version::Version};
use crustacean_runtime::{fault::Fault, host::Operation};
use futures::FutureExt;

use bench::{
    Bench, Dice,
    desk::{Desk, Paper},
    store::{Attempt, Store},
};

const TAG: Bytes = Bytes::from_static(b"nightly");
const JOB: Uid = Uid([1, 2]);

fn settled<T: 'static>(value: T) -> Operation<T> {
    async move { Ok(value) }.boxed_local()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Opening {
    Held,
    Released,
}

#[derive(Clone)]
struct Folder {
    store: Store,
    openings: Rc<RefCell<Vec<Opening>>>,
    contents: Rc<RefCell<Vec<u8>>>,
}

impl Folder {
    fn note(&self) {
        let begin = BackupRecords::of(JOB).snapshot_begin().key;
        self.openings
            .borrow_mut()
            .push(match self.store.is_held_by_a_reader_of(&begin) {
                true => Opening::Held,
                false => Opening::Released,
            });
    }
}

impl LogFile for Folder {
    fn name(&self) -> String {
        "ranges".into()
    }

    fn size(&self) -> i64 {
        self.contents.borrow().len() as i64
    }

    fn append(&self, contents: Bytes) -> Operation<()> {
        self.note();
        self.contents.borrow_mut().extend_from_slice(&contents);
        settled(())
    }

    fn finish(&self) -> Operation<()> {
        self.note();
        settled(())
    }
}

impl Archive for Folder {
    type File = Self;
    type Source = Self;
    type Account = Nothing;
    type Database = Store;

    fn place(&self) -> Place {
        Place {
            url: Bytes::new(),
            proxy: None,
            key_file: None,
        }
    }

    fn describe(&self, _: Depth) -> Operation<Nothing> {
        settled(Nothing)
    }

    fn through_proxy(&self) -> Result<Self, Fault> {
        Ok(self.clone())
    }

    fn open(&self, _: &Bytes) -> Operation<Self> {
        settled(self.clone())
    }

    fn restorable(&self, _: Wanted<'_>) -> Operation<Option<Restorable>> {
        settled(None)
    }

    fn create_log(&self, _: Version, _: Version, _: i64) -> Operation<Self> {
        settled(self.clone())
    }

    fn create_range(&self, _: RangeFileName) -> Operation<Self> {
        settled(self.clone())
    }

    fn conclude_snapshot(&self, _: &Manifest) -> Operation<()> {
        settled(())
    }
}

impl Source for Folder {
    fn name(&self) -> String {
        LogFile::name(self)
    }

    fn read_ranges(&self, _: Block) -> Operation<Bytes> {
        settled(Bytes::copy_from_slice(&self.contents.borrow()))
    }

    fn read_logs(&self, block: Block) -> Operation<Bytes> {
        self.read_ranges(block)
    }
}

#[derive(Clone)]
struct Nobody;

impl Tenants for Nobody {
    fn check(&self, _: &[u8]) -> Operation<()> {
        settled(())
    }

    fn knows(&self, _: i64) -> Operation<Option<()>> {
        settled(None)
    }
}

struct Unlocked;

impl Vault for Unlocked {
    type Key = i64;

    fn latest(&self, _: i64) -> Operation<CipherKeys<i64>> {
        unreachable!("the backup is not encrypted")
    }

    fn freshness(&self, _: &i64) -> Freshness {
        unreachable!("the backup is not encrypted")
    }

    fn domain(&self, key: &i64) -> i64 {
        *key
    }

    fn vector(&self) -> [u8; VECTOR_BYTES] {
        [0; VECTOR_BYTES]
    }

    fn frame(&self) -> Frame {
        unreachable!("the backup is not encrypted")
    }

    fn seal(&self, _: &CipherKeys<i64>, _: &[u8; VECTOR_BYTES], _: &[u8]) -> Result<Sealed, Fault> {
        unreachable!("the backup is not encrypted")
    }
}

impl Unsealer for Unlocked {
    fn domain(&self, _: &SealedBlock) -> Result<i64, Fault> {
        unreachable!("the backup is not encrypted")
    }

    fn unseal(&self, _: SealedBlock) -> Operation<Bytes> {
        unreachable!("the backup is not encrypted")
    }
}

#[derive(Clone)]
struct Cellar {
    desk: Desk,
    folder: Folder,
    knobs: Rc<Knobs>,
}

struct Nothing;

impl Account<Store> for Nothing {
    fn date(&self, _: &Store) -> Operation<()> {
        settled(())
    }

    fn text(&self) -> String {
        String::new()
    }

    fn last_restorable(&self) -> Option<Version> {
        None
    }

    fn logs_end(&self) -> Option<Version> {
        None
    }
}

impl Craft<Cellar> for Nothing {
    fn execute(&self, _: &Store, _: &Paper) -> Operation<()> {
        settled(())
    }

    fn finish(&self, _: &TransactionOf<Cellar>, _: &Paper) -> Operation<()> {
        settled(())
    }

    fn blame(&self, _: &Store, _: &Paper, _: Fault) -> Operation<()> {
        settled(())
    }
}

impl Workshop for Cellar {
    type Host = Bench;
    type Database = Store;
    type Task = Paper;
    type Craft = Nothing;

    fn host(&self) -> &Bench {
        &self.desk.bench
    }

    fn unique_id(&self) -> Uid {
        self.desk.unique_id()
    }

    fn row_limit(&self) -> usize {
        self.desk.row_limit()
    }

    fn blank_task(&self) -> Paper {
        self.desk.blank_task()
    }

    fn craft(&self, _: Option<&Bytes>) -> Result<Option<Nothing>, Fault> {
        Ok(None)
    }

    fn count(&self, _: Tally) {}

    fn publish_tallies(&self) {}
}

impl Keeper for Cellar {
    fn read_limit(&self) -> i32 {
        1_000_000
    }

    fn row_bytes(&self) -> i64 {
        self.knobs.row_bytes
    }

    fn milestones(&self) -> &Milestones {
        &self.desk.milestones
    }

    fn explain(&self, fault: Fault) -> String {
        format!("{fault:?}")
    }

    fn dated(&self, epochs: i64) -> String {
        epochs.to_string()
    }

    fn database_of(&self, _: &Attempt) -> Store {
        self.folder.store.clone()
    }
}

impl Depot for Cellar {
    type Archive = Folder;
    type Tenants = Nobody;
    type Vault = Unlocked;

    fn knobs(&self) -> &Knobs {
        &self.knobs
    }

    fn meet_agent(&self) {}

    fn archive(&self, _: &Bytes) -> Result<Folder, Fault> {
        Ok(self.folder.clone())
    }

    fn open(&self, _: &Place) -> Result<Folder, Fault> {
        Ok(self.folder.clone())
    }

    fn order_text(&self, _: &Order<'_>) -> Bytes {
        Bytes::new()
    }

    fn found(&self, _: &Place) -> Operation<Founded> {
        unreachable!("the folder exists already")
    }

    fn describe(&self, _: &Place) -> Result<Bytes, Fault> {
        unreachable!("the folder exists already")
    }

    fn standard_ranges(&self) -> Vec<KeyRange> {
        Vec::new()
    }

    fn configuration(&self, _: &Store) -> Operation<Configuration> {
        settled(Configuration {
            workers: Workers::Disabled,
            encryption: Encryption::Off,
            tenancy: Tenancy::Other,
        })
    }

    fn enable_workers(&self, _: &Store) -> Operation<()> {
        settled(())
    }

    fn tenants(&self, _: &Store) -> Operation<Nobody> {
        settled(Nobody)
    }

    fn vault(&self, _: &Store) -> Unlocked {
        Unlocked
    }
}

fn cellar(bench: &Bench) -> Cellar {
    Cellar {
        desk: Desk::new(bench, 1_000_000),
        folder: Folder {
            store: Store::new(bench).calm(),
            openings: Rc::default(),
            contents: Rc::default(),
        },
        knobs: Rc::new(Knobs {
            versions_per_second: 1_000,
            poll_versions_per_second: 1_000,
            least_wait_seconds: 0.1,
            block_versions: 1_000,
            row_limit: 1_000,
            lock_bytes: 10_000_000,
            row_bytes: 1_000,
            shard_tasks: 10,
            log_blocks: 10,
            range_file_block_bytes: 10_000,
            log_file_block_bytes: 10_000,
            dispatched_tasks: 10,
            dispatch_seconds: 1,
            poll_seconds: 1,
            restore_tasks: 10,
            restore_batch: 10,
            restore_write_bytes: 1_000_000,
            restore_ranges: 10,
            spin_seconds: 0.1,
            highest_priority: 1,
        }),
    }
}

async fn back_up(shop: Shop<Cellar>, range: KeyRange) -> Result<(), Fault> {
    let store = shop.depot.folder.store.clone();
    let records = BackupRecords::of(JOB);
    transact(&store, async |transaction| {
        ACCESS
            .iter()
            .try_for_each(|privilege| transaction.claim(*privilege))?;
        let claim = Claim {
            job: JOB,
            standing: Standing::Active,
        };
        claim_of(BACKUP_AGENT, &TAG).set(transaction, &claim)?;
        records.tag().set(transaction, &TAG)?;
        records.snapshot_begin().set(transaction, &Version(1))?;
        transaction.set(&records.container(), b"cellar")?;
        let order = RangeOrder {
            priority: Priority::LOWEST,
            range: range.clone(),
            completion: Completion::Signalling(Bytes::new()),
            at: None,
        };
        back_range::begin_range_order(&shop, transaction, &records, order).await
    })
    .await
    .map(|_| ())?;
    let claimed = transact(&store, async |transaction| {
        shop.bucket.access.claim(transaction)?;
        shop.bucket.claim_one(&shop.depot, transaction).await
    })
    .await?
    .expect("the range task was added");
    back_range::execute(shop, store, claimed).await
}

#[test]
fn a_range_file_is_written_while_its_opening_transaction_is_held() {
    let bench = Bench::new(&Dice::seeded(523));
    let cellar = cellar(&bench);
    let folder = cellar.folder.clone();
    folder.store.set(b"a/1", Bytes::from_static(b"one"));
    folder.store.set(b"a/2", Bytes::from_static(b"two"));
    let shop = Shop {
        bucket: cellar.desk.bucket.clone(),
        depot: cellar,
    };
    let range = KeyRange::starting_with(Bytes::from_static(b"a/"));
    bench.finish(&Actor::launch(back_up(shop, range))).unwrap();
    let openings = folder.openings.borrow();
    assert!(!openings.is_empty());
    assert!(openings.iter().all(|opening| *opening == Opening::Held));
    assert!(!folder.contents.borrow().is_empty());
    let begin = BackupRecords::of(JOB).snapshot_begin().key;
    assert!(!folder.store.is_held_by_a_reader_of(&begin));
}
