use std::{cell::RefCell, fs, ops::Range, path::PathBuf, rc::Rc};

use bytes::Bytes;
use crustacean_coordination::store::{Presence, Row, Store};
use crustacean_core::key::KeyRange;
use crustacean_native_files::disk::Disk;
use crustacean_runtime::{fault::Fault, host::Operation};
use crustacean_storage::{
    batch::Journaling,
    checksum::Checksum,
    journal::Journal,
    memory::{LogEnding, MemoryStore, Settings},
    queue::DiskQueue,
    ring::{Paths, Tuning},
    snapshot::{Compression, Replacement},
    table::{Change, Limits, Order},
};
use futures::{FutureExt, future::pending};

const EXTENSION: &str = "fdq";
const MEBIBYTE: i64 = 1 << 20;
const TUNING: Tuning = Tuning {
    extension: 10 * MEBIBYTE,
    shrinkage: 100 * MEBIBYTE,
    longest_truncate: 2 << 30,
    hard_limit: 3_000_000_000,
    removal_step: 500_000_000,
    removal_interval: 1.0,
    alarming_size: None,
};
const SETTINGS: Settings = Settings {
    memory_limit: 500_000_000,
    replacement_bytes: 100_000,
    refresh_interval: 0.5,
    journaling: Journaling::On,
    replacement: Replacement::Settled,
    ending: LogEnding::Ragged,
    compression: Compression::Deltas,
};

pub struct LocalStore {
    disk: Disk,
    folder: PathBuf,
    stem: &'static str,
    opened: RefCell<Option<Rc<MemoryStore<Disk>>>>,
}

impl LocalStore {
    pub fn in_folder(disk: Disk, folder: PathBuf, stem: &'static str) -> Self {
        Self {
            disk,
            folder,
            stem,
            opened: RefCell::default(),
        }
    }

    fn open(&self) -> Rc<MemoryStore<Disk>> {
        fs::create_dir_all(&self.folder).unwrap_or_default();
        let paths = Paths {
            stem: self.folder.join(self.stem).to_string_lossy().into_owned(),
            extension: EXTENSION.to_owned(),
        };
        let queue = DiskQueue::new(self.disk.clone(), paths, Checksum::Crc32c, TUNING);
        MemoryStore::open(self.disk.clone(), Journal::new(queue, None), SETTINGS)
    }

    fn store(&self) -> Rc<MemoryStore<Disk>> {
        let mut opened = self.opened.borrow_mut();
        opened.get_or_insert_with(|| self.open()).clone()
    }

    fn once_recovered<T: 'static>(
        &self,
        read: impl FnOnce(&MemoryStore<Disk>) -> T + 'static,
    ) -> Operation<T> {
        let store = self.store();
        async move {
            store.recovered().await?;
            Ok(read(&store))
        }
        .boxed_local()
    }
}

impl Store for LocalStore {
    fn presence(&self) -> Presence {
        let is_stored = ["0", "1"].iter().any(|half| {
            let name = format!("{}{half}.{EXTENSION}", self.stem);
            self.folder.join(name).exists()
        });
        match self.opened.borrow().is_some() || is_stored {
            true => Presence::Present,
            false => Presence::Absent,
        }
    }

    fn read(&self, key: &Bytes) -> Operation<Option<Bytes>> {
        let key = key.clone();
        self.once_recovered(move |store| store.get(&key))
    }

    fn scan(&self, range: Range<Bytes>) -> Operation<Vec<Row>> {
        let rows = self.once_recovered(move |store| {
            let limits = Limits {
                rows: usize::MAX,
                bytes: i64::MAX,
            };
            let row = |row: crustacean_storage::table::Row| Row {
                key: row.key,
                value: row.value,
            };
            let range = KeyRange::new(range.start, range.end).map_err(Fault::genuine)?;
            let scan = store.scan(&range, limits, Order::Ascending);
            Ok(scan.rows.into_iter().map(row).collect())
        });
        async move { rows.await? }.boxed_local()
    }

    fn set(&self, key: &Bytes, value: &Bytes) -> Result<(), Fault> {
        self.store().change(Change::Set {
            key: key.clone(),
            value: value.clone(),
        });
        Ok(())
    }

    fn clear(&self, key: &Bytes) -> Result<(), Fault> {
        self.store()
            .change(Change::Clear(KeyRange::single(key.clone())));
        Ok(())
    }

    fn commit(&self) -> Operation<()> {
        self.store().commit().boxed_local()
    }

    fn clear_range(&self, range: Range<Bytes>) -> Result<(), Fault> {
        let range = KeyRange::new(range.start, range.end).map_err(Fault::genuine)?;
        self.store().change(Change::Clear(range));
        Ok(())
    }

    fn failure(&self) -> Operation<()> {
        pending().boxed_local()
    }
}
