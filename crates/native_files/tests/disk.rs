use std::{collections::BTreeMap, env, fs, path::PathBuf, process, rc::Rc};

use bytes::Bytes;
use crustacean_core::key::KeyRange;
use crustacean_native_files::disk::Disk;
use crustacean_reactor::{
    journal::Silence,
    reactor::{Pace, Reactor},
};
use crustacean_runtime::fault::Fault;
use crustacean_storage::{
    batch::Journaling,
    checksum::Checksum,
    host::{File, Opening, PageRun, Removal, Volume},
    journal::Journal,
    memory::{LogEnding, MemoryStore, Settings},
    page::{PAGE_SIZE, Page},
    queue::DiskQueue,
    ring::{Disposal, Paths, Tuning},
    snapshot::{Compression, Replacement},
    table::{Change, Limits, Order},
};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let path = env::temp_dir().join(format!("crustacean-disk-{}-{name}", process::id()));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self, name: &str) -> String {
        self.0.join(name).to_str().unwrap().to_owned()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap_or_default();
    }
}

fn run<T: 'static, F: Future<Output = Result<T, Fault>> + 'static>(
    work: impl FnOnce(Disk) -> F,
) -> Result<T, Fault> {
    let reactor = Reactor::new(Pace::default(), Silence).unwrap();
    let disk = Disk::new(reactor.clone()).unwrap();
    reactor.block_on(work(disk)).unwrap()
}

fn page(fill: u8) -> Page {
    Page::from([fill; PAGE_SIZE])
}

#[test]
fn a_new_file_appears_only_once_it_is_synced() {
    let scratch = Scratch::new("appears");
    let path = scratch.path("data");
    let expected = path.clone();
    let read = run(|disk| async move {
        let file = disk.open(&path, Opening::Creating).await?;
        file.write(0, PageRun::from(vec![page(1), page(2)])).await?;
        assert!(!fs::exists(&path).unwrap());
        file.sync().await?;
        assert!(fs::exists(&path).unwrap());
        file.zero(PAGE_SIZE as i64, PAGE_SIZE as i64).await?;
        assert_eq!(file.size().await?, 2 * PAGE_SIZE as i64);
        let pages = file.read(0, 5).await?;
        file.truncate(PAGE_SIZE as i64).await?;
        assert_eq!(file.size().await?, PAGE_SIZE as i64);
        Ok(pages
            .iter()
            .map(|page| page.as_bytes()[7])
            .collect::<Vec<u8>>())
    });
    assert_eq!(read, Ok(vec![1, 0]));
    assert_eq!(fs::read(expected).unwrap(), [1; PAGE_SIZE]);
}

#[test]
fn missing_and_removed_files_are_reported() {
    let scratch = Scratch::new("missing");
    let path = scratch.path("data");
    let outcome = run(|disk| async move {
        let missing = disk.open(&path, Opening::Existing).await.err();
        disk.open(&path, Opening::Creating).await?.sync().await?;
        disk.remove(&path, Removal::Durable).await?;
        Ok((missing, disk.open(&path, Opening::Existing).await.err()))
    });
    assert_eq!(outcome, Ok((Some(Fault::MISSING), Some(Fault::MISSING))));
}

const PAGE: i64 = PAGE_SIZE as i64;

struct Session {
    queue: Rc<DiskQueue<Disk>>,
    store: Rc<MemoryStore<Disk>>,
}

impl Session {
    fn open(disk: &Disk, stem: String) -> Self {
        let paths = Paths {
            stem,
            extension: "fdq".to_owned(),
        };
        let tuning = Tuning {
            extension: 10 * PAGE,
            shrinkage: 20 * PAGE,
            longest_truncate: 40 * PAGE,
            hard_limit: 8 * PAGE,
            removal_step: 4 * PAGE,
            removal_interval: 1.0,
            alarming_size: None,
        };
        let queue = DiskQueue::new(disk.clone(), paths, Checksum::Xxh3, tuning);
        let settings = Settings {
            memory_limit: 1 << 30,
            replacement_bytes: 1_000,
            refresh_interval: 1.0,
            journaling: Journaling::On,
            replacement: Replacement::Settled,
            ending: LogEnding::Ragged,
            compression: Compression::Deltas,
        };
        let journal = Journal::new(queue.clone(), None);
        Self {
            store: MemoryStore::open(disk.clone(), journal, settings),
            queue,
        }
    }
}

fn row(number: u32) -> (Bytes, Bytes) {
    let value = vec![number as u8; 100 + number as usize % 900];
    (Bytes::from(format!("key{number:06}")), Bytes::from(value))
}

#[test]
fn the_memory_store_survives_a_restart_on_a_real_disk() {
    let scratch = Scratch::new("store");
    let stem = scratch.path("store-");
    let expected: BTreeMap<Bytes, Bytes> = (0..5_000).map(row).collect();
    let writing = stem.clone();
    run(|disk| async move {
        let session = Session::open(&disk, writing);
        session.store.recovered().await?;
        for batch in 0..50 {
            for (key, value) in (batch * 100..(batch + 1) * 100).map(row) {
                session.store.change(Change::Set { key, value });
            }
            session.store.clone().commit().await?;
        }
        for (key, value) in (9_000..9_100).map(row) {
            session.store.change(Change::Set { key, value });
        }
        session.store.close();
        session.queue.close(Disposal::Keep);
        session.queue.stopped().await
    })
    .unwrap();
    let found = run(|disk| async move {
        let session = Session::open(&disk, stem);
        session.store.recovered().await?;
        let limits = Limits {
            rows: usize::MAX,
            bytes: i64::MAX,
        };
        let scan = session
            .store
            .scan(&KeyRange::everything(), limits, Order::Ascending);
        let rows = scan.rows.into_iter().map(|row| (row.key, row.value));
        Ok(rows.collect::<BTreeMap<Bytes, Bytes>>())
    });
    assert_eq!(found.unwrap(), expected);
}
