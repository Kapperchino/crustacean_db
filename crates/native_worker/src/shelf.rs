use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

use bytes::Bytes;
use crustacean_backup::database::{
    Database, Dialect, Privilege, Transaction, persevere, persevere_unless,
};
use crustacean_core::{key::KeyRange, protocol::Continuation, version::Version};
use crustacean_grv_proxy::client_settings::{LegacySettings, Migration, SettingsVersion};
use crustacean_native_database::{database::NativeDatabase, transaction::NativeTransaction};
use crustacean_native_network::service::Inbox;
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
};
use crustacean_wire::{
    domain::Flag,
    interface::{
        common::RangeResult,
        proxy::{GlobalConfigReply, GlobalConfigRequest},
    },
};
use futures::{FutureExt, future::select, select_biased};

use crate::voice::Voice;

const VERSION_KEY: &[u8] = b"\xff/globalConfig/v";
const FIRST_KEY: &[u8] = b"\xff/globalConfig/k/";
const LAST_KEY: &[u8] = b"\xff/globalConfig/k0";
const MIGRATED: &[u8] = b"\xff\x02/fdbClientInfo/migrated/";
const OLD_RATE: &[u8] = b"\xff\x02/fdbClientInfo/client_txn_sample_rate/";
const OLD_LIMIT: &[u8] = b"\xff\x02/fdbClientInfo/client_txn_size_limit/";
const NEW_RATE: &[u8] = b"\xff\xff/global_config/config/fdb_client_info/client_txn_sample_rate";
const NEW_LIMIT: &[u8] = b"\xff\xff/global_config/config/fdb_client_info/client_txn_size_limit";
const ENABLE_SPECIAL_WRITES: i32 = 713;
const MOST_ROWS: usize = 1_000_000;
const PATIENCE: f64 = 10.0;
const INTERVAL: f64 = 1.0;
const MIGRATION_PATIENCE: f64 = 5.0;

pub struct Shelf {
    voice: Voice,
    database: NativeDatabase,
    version: Cell<SettingsVersion>,
    entries: RefCell<RangeResult>,
}

impl Drop for Shelf {
    fn drop(&mut self) {
        self.database.close();
    }
}

fn nothing() -> RangeResult {
    RangeResult {
        rows: Vec::new(),
        more: Continuation::Exhausted,
        read_through: None,
        read_to_begin: Flag::Off,
        read_through_end: Flag::Off,
    }
}

fn eight(value: &Bytes) -> Option<[u8; 8]> {
    value.first_chunk().copied()
}

impl Shelf {
    pub fn over(voice: Voice, database: NativeDatabase) -> Rc<Self> {
        Rc::new(Self {
            voice,
            database,
            version: Cell::default(),
            entries: RefCell::new(nothing()),
        })
    }

    async fn within(
        &self,
        seconds: f64,
        work: impl Future<Output = Result<(), Fault>>,
    ) -> Result<(), Fault> {
        let late = self.voice.pause(seconds, Priority::DEFAULT_DELAY);
        select(Box::pin(work), late).await.factor_first().0
    }

    async fn refresh(&self) -> Result<(), Fault> {
        let keys = KeyRange::new(Bytes::from_static(FIRST_KEY), Bytes::from_static(LAST_KEY))
            .map_err(Fault::genuine)?;
        let privileges = [Privilege::ReadSystemKeys, Privilege::LockAware];
        let transaction = self.database.begin(Dialect::ReadsItsWrites);
        let read = persevere(&transaction, &privileges, async |transaction| {
            let version = transaction.get(VERSION_KEY).await?;
            let rows = transaction.scan(&keys, MOST_ROWS).await?;
            Ok((version, rows.every()))
        });
        let (version, rows) = read.await?;
        let stored = version.as_ref().and_then(eight);
        self.version.set(self.version.get().refreshed(stored));
        let rows = rows.into_iter().map(|row| crustacean_core::protocol::Row {
            key: row.key,
            value: row.value,
        });
        self.entries.replace(RangeResult {
            rows: rows.collect(),
            ..nothing()
        });
        Ok(())
    }

    async fn migrate(&self) -> Result<(), Fault> {
        let transaction = self.database.begin(Dialect::ReadsItsWrites);
        let privileges = [Privilege::SystemKeys, Privilege::LockAware];
        let moved = persevere_unless(
            &transaction,
            &privileges,
            |_| false,
            async |transaction: &NativeTransaction| match transaction.get(MIGRATED).await? {
                Some(_) => Ok(()),
                None => move_settings(transaction).await,
            },
        );
        let failed = moved.await.err();
        failed.into_iter().for_each(|fault| {
            let failure = Event::new(Severity::Alarm, c"GlobalConfigMigrationError").unnamed();
            self.voice.report(failure.because(fault));
        });
        Ok(())
    }

    fn next_refresh(self: &Rc<Self>) -> Operation<()> {
        let shelf = self.clone();
        async move {
            let rest = shelf.voice.pause(INTERVAL, Priority::DEFAULT_DELAY);
            shelf.within(PATIENCE, shelf.refresh()).await?;
            rest.await
        }
        .boxed_local()
    }

    pub async fn serve(self: Rc<Self>, inbox: Inbox<GlobalConfigRequest>) -> Result<(), Fault> {
        let mut refreshed = self.next_refresh().fuse();
        self.within(MIGRATION_PATIENCE, self.migrate()).await?;
        loop {
            let mut asked = Box::pin(inbox.next()).fuse();
            select_biased! {
                asked = asked => {
                    let asked = asked?;
                    let known = SettingsVersion(asked.request.last_known.0);
                    let served = self.version.get().serve(known);
                    asked.caller.answer(served.map(|version| GlobalConfigReply {
                        entries: self.entries.borrow().clone(),
                        version: Version(version.0),
                    }));
                }
                done = refreshed => {
                    done?;
                    refreshed = self.next_refresh().fuse();
                }
            }
        }
    }
}

async fn move_settings(transaction: &NativeTransaction) -> Result<(), Fault> {
    let rate = transaction.get(OLD_RATE).await?;
    let limit = transaction.get(OLD_LIMIT).await?;
    transaction.option(ENABLE_SPECIAL_WRITES, None)?;
    transaction.set(MIGRATED, b"1")?;
    let migration = Migration::from(LegacySettings {
        sample_rate: rate.as_ref().and_then(eight).map(f64::from_le_bytes),
        size_limit: limit.as_ref().and_then(eight).map(i64::from_le_bytes),
    });
    let moved = [
        (NEW_RATE, migration.sample_rate),
        (NEW_LIMIT, migration.size_limit),
    ];
    moved
        .iter()
        .filter_map(|(key, value)| value.as_ref().map(|value| (key, value)))
        .try_for_each(|(key, value)| transaction.set(key, value))?;
    transaction.commit().await
}
