use std::{cell::Cell, rc::Rc};

use bytes::Bytes;
use crustacean_backup::database::{Database, Dialect, Privilege, Row, Transaction, persevere};
use crustacean_core::{
    key::KeyRange,
    system::{GLOBAL_CONFIG, GLOBAL_CONFIG_VERSION},
};
use crustacean_runtime::{
    event::{Event, Reporter, Severity},
    eventual::Eventual,
    fault::Fault,
    host::{Host, Operation},
    priority::Priority,
    term::{Farewell, attend},
};
use futures::future::{Either, select, try_join};

use crate::client_settings::{LegacySettings, Migration, SettingsVersion};

const MIGRATED: &[u8] = b"\xff\x02/fdbClientInfo/migrated/";
const LEGACY_SAMPLE_RATE: &[u8] = b"\xff\x02/fdbClientInfo/client_txn_sample_rate/";
const LEGACY_SIZE_LIMIT: &[u8] = b"\xff\x02/fdbClientInfo/client_txn_size_limit/";
const SAMPLE_RATE: &[u8] = b"\xff\xff/global_config/config/fdb_client_info/client_txn_sample_rate";
const SIZE_LIMIT: &[u8] = b"\xff\xff/global_config/config/fdb_client_info/client_txn_size_limit";

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(C)]
pub struct Timing {
    pub longest_migration: f64,
    pub longest_refresh: f64,
    pub refresh_interval: f64,
    pub most_rows: usize,
}

pub trait SettingsDesk: 'static {
    type Host: Host;
    type Database: Database;

    fn host(&self) -> &Self::Host;
    fn database(&self) -> &Self::Database;
    fn timing(&self) -> Timing;
    fn request(&self) -> Operation<SettingsVersion>;
    fn keep(&self, settings: &[Row]);
    fn serve(&self, version: SettingsVersion);
    fn refuse(&self, fault: Fault);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Finish {
    Done,
    Overdue,
}

async fn finish_within<H: Host>(
    host: H,
    seconds: f64,
    work: impl Future<Output = Result<(), Fault>> + 'static,
) -> Result<Finish, Fault> {
    let work = Eventual::launch(work);
    let deadline = host.pause(seconds, Priority::DEFAULT_DELAY);
    match select(work.into_future(), deadline).await {
        Either::Left((done, _)) => done.map(|()| Finish::Done),
        Either::Right((elapsed, _)) => elapsed.map(|()| Finish::Overdue),
    }
}

struct Office<D> {
    desk: D,
    version: Cell<SettingsVersion>,
}

struct Mourner<H>(H);

impl<H: Host> Farewell for Mourner<H> {
    fn part(&self, outcome: Result<(), Fault>) -> Result<(), Fault> {
        outcome.inspect_err(|fault| {
            self.0.report(
                Event::info(c"GlobalConfigRetryableMigrationError")
                    .by(Reporter::Nobody)
                    .because(*fault)
                    .once_per_second(),
            );
        })
    }
}

fn decoded(stored: Option<Bytes>) -> Result<Option<[u8; 8]>, Fault> {
    let decode = |stored: Bytes| stored.first_chunk().copied();
    stored
        .map(|stored| {
            decode(stored).ok_or_else(|| Fault::violated("a stored setting has eight bytes"))
        })
        .transpose()
}

async fn migrate_once(transaction: &impl Transaction) -> Result<(), Fault> {
    match transaction.get(MIGRATED).await? {
        Some(_) => Ok(()),
        None => {
            let sample_rate = transaction.get(LEGACY_SAMPLE_RATE).await?;
            let size_limit = transaction.get(LEGACY_SIZE_LIMIT).await?;
            transaction.claim(Privilege::SpecialWrites)?;
            transaction.set(MIGRATED, b"1")?;
            let migration = Migration::from(LegacySettings {
                sample_rate: decoded(sample_rate)?.map(f64::from_le_bytes),
                size_limit: decoded(size_limit)?.map(i64::from_le_bytes),
            });
            [
                (SAMPLE_RATE, migration.sample_rate),
                (SIZE_LIMIT, migration.size_limit),
            ]
            .into_iter()
            .filter_map(|(key, value)| value.map(|value| (key, value)))
            .try_for_each(|(key, value)| transaction.set(key, &value))?;
            transaction.commit().await
        }
    }
}

impl<D: SettingsDesk> Office<D> {
    async fn migrate(self: Rc<Self>) -> Result<(), Fault> {
        let host = self.desk.host();
        let transaction = self.desk.database().begin(Dialect::ReadsItsWrites);
        let mourner = Rc::new(Mourner(host.clone()));
        let migrated = persevere(
            &transaction,
            &[Privilege::SystemKeys],
            async |transaction| attend(mourner.clone(), migrate_once(transaction)).await,
        )
        .await;
        if let Err(fault) = migrated {
            host.report(
                Event::new(Severity::Alarm, c"GlobalConfigMigrationError")
                    .by(Reporter::Nobody)
                    .because(fault),
            );
        }
        Ok(())
    }

    async fn refresh(self: Rc<Self>) -> Result<(), Fault> {
        let transaction = self.desk.database().begin(Dialect::ReadsItsWrites);
        let rows = self.desk.timing().most_rows;
        let settings = KeyRange::starting_with(Bytes::from_static(GLOBAL_CONFIG));
        let (version, settings) = persevere(
            &transaction,
            &[Privilege::ReadSystemKeys],
            async |transaction| {
                let version = Eventual::launch(transaction.get(GLOBAL_CONFIG_VERSION));
                let settings = Eventual::launch(transaction.scan(&settings, rows));
                let version = version.into_future().await?;
                Ok((version, settings.into_future().await?.every()))
            },
        )
        .await?;
        self.desk.keep(&settings);
        let version = self.version.get().refreshed(decoded(version)?);
        self.version.set(version);
        Ok(())
    }

    fn renewal(self: &Rc<Self>) -> Eventual<()> {
        let host = self.desk.host();
        let Timing {
            longest_refresh,
            refresh_interval,
            ..
        } = self.desk.timing();
        let refresh = self.clone().refresh();
        let refreshed = Eventual::launch(finish_within(host.clone(), longest_refresh, refresh));
        let pause = host.pause(refresh_interval, Priority::DEFAULT_DELAY);
        Eventual::launch(async move { try_join(refreshed.into_future(), pause).await.map(|_| ()) })
    }

    fn answer(&self, known: SettingsVersion) {
        match self.version.get().serve(known) {
            Ok(version) => self.desk.serve(version),
            Err(code) => self.desk.refuse(Fault::genuine(code)),
        }
    }
}

pub async fn serve_settings(desk: impl SettingsDesk) -> Result<(), Fault> {
    let office = Rc::new(Office {
        desk,
        version: Cell::default(),
    });
    let mut renewal = office.renewal();
    let longest = office.desk.timing().longest_migration;
    let host = office.desk.host().clone();
    finish_within(host, longest, office.clone().migrate()).await?;
    loop {
        match select(office.desk.request(), renewal.clone().into_future()).await {
            Either::Left((known, _)) => office.answer(known?),
            Either::Right((renewed, _)) => {
                renewed?;
                renewal = office.renewal();
            }
        }
    }
}
