use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    protocol::{Query, Request, Response},
    version::Version,
};
use tokio::runtime::Handle;

use crate::{
    cluster::Cluster,
    connection::Connection,
    dialect::{ApiVersion, Dialect},
    options::{Adjustment, Options, Setting},
    tenant::{Space, Tenant},
    transaction::Transaction,
    work::Baseline,
};

const DEFAULT_MAX_WATCHES: usize = 10_000;

pub fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

struct Defaults {
    settings: BTreeMap<i32, Result<Setting, ErrorCode>>,
    snapshot_visibility: i32,
    invalid: Option<ErrorCode>,
}

struct Link {
    cluster: Arc<Cluster>,
    connection: Connection,
}

struct Shared {
    runtime: Handle,
    link: Result<Link, ErrorCode>,
    dialect: Dialect,
    defaults: Mutex<Defaults>,
    watches: AtomicUsize,
    max_watches: AtomicUsize,
}

pub struct WatchSlot(Database);

impl Drop for WatchSlot {
    fn drop(&mut self) {
        self.0.0.watches.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Clone)]
pub struct Database(Arc<Shared>);

impl Database {
    pub fn open(runtime: Handle, cluster: Result<Cluster, ErrorCode>, version: ApiVersion) -> Self {
        let dialect = Dialect::from(version);
        let link = cluster.map(Arc::new).map(|cluster| Link {
            connection: Connection::open(&runtime, cluster.clone()),
            cluster,
        });
        Self(Arc::new(Shared {
            runtime,
            defaults: Mutex::new(Defaults {
                settings: BTreeMap::new(),
                snapshot_visibility: dialect.snapshot_visibility,
                invalid: link.as_ref().err().copied(),
            }),
            link,
            dialect,
            watches: AtomicUsize::new(0),
            max_watches: AtomicUsize::new(DEFAULT_MAX_WATCHES),
        }))
    }

    pub fn transaction(&self) -> Transaction {
        Transaction::new(self.clone(), Space::Database)
    }

    pub fn tenant_transaction(&self, tenant: Arc<Tenant>) -> Transaction {
        Transaction::new(self.clone(), Space::Tenant(tenant))
    }

    pub fn runtime(&self) -> &Handle {
        &self.0.runtime
    }

    fn link(&self) -> Result<&Link, ErrorCode> {
        self.0.link.as_ref().map_err(|error| *error)
    }

    pub fn cluster(&self) -> Result<&Cluster, ErrorCode> {
        self.link().map(|link| link.cluster.as_ref())
    }

    pub fn connection(&self) -> Result<&Connection, ErrorCode> {
        self.link().map(|link| &link.connection)
    }

    pub fn dialect(&self) -> &Dialect {
        &self.0.dialect
    }

    pub fn baseline(&self) -> Baseline {
        let defaults = lock(&self.0.defaults);
        let options = Options::new(defaults.snapshot_visibility, self.0.dialect.address_format);
        Baseline {
            options: defaults
                .settings
                .values()
                .flatten()
                .fold(options, Options::with),
            invalid: defaults.invalid.or_else(|| {
                defaults
                    .settings
                    .values()
                    .find_map(|setting| setting.as_ref().err().copied())
            }),
        }
    }

    pub fn defer(&self, outcome: Result<(), ErrorCode>) {
        let mut defaults = lock(&self.0.defaults);
        defaults.invalid = defaults.invalid.or(outcome.err());
    }

    pub fn set_default(&self, code: i32, setting: Result<Setting, ErrorCode>) {
        lock(&self.0.defaults).settings.insert(code, setting);
    }

    pub fn adjust_snapshot_visibility(&self, adjustment: Adjustment) {
        let mut defaults = lock(&self.0.defaults);
        defaults.snapshot_visibility = adjustment.apply(defaults.snapshot_visibility);
    }

    pub fn set_max_watches(&self, limit: usize) {
        self.0.max_watches.store(limit, Ordering::Relaxed);
    }

    pub fn reserve_watch(&self) -> Result<WatchSlot, ErrorCode> {
        let limit = self.0.max_watches.load(Ordering::Relaxed);
        self.0
            .watches
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                (count < limit).then_some(count + 1)
            })
            .map(|_| WatchSlot(self.clone()))
            .map_err(|_| ErrorCode::TOO_MANY_WATCHES)
    }

    pub async fn read_version(&self) -> Result<Version, ErrorCode> {
        match self.connection()?.persist(Request::ReadVersion).await {
            Response::ReadVersion(version) => Ok(version),
            other => Err(failure(other)),
        }
    }

    pub async fn reboot(&self) -> Result<(), ErrorCode> {
        let _ = self.connection()?.attempt(Request::Reboot).await;
        Ok(())
    }

    pub async fn read(&self, version: Version, query: Query) -> Result<Response, ErrorCode> {
        match self
            .connection()?
            .persist(Request::Read { version, query })
            .await
        {
            Response::Failed(error) => Err(error),
            response => Ok(response),
        }
    }

    pub async fn read_latest(&self, query: Query) -> Result<Response, ErrorCode> {
        let version = self.read_version().await?;
        self.read(version, query).await
    }

    pub async fn wait_for_change(
        &self,
        key: Bytes,
        known: Option<Bytes>,
        version: Version,
    ) -> Result<(), ErrorCode> {
        let request = Request::Watch {
            key,
            known,
            version,
        };
        match self.connection()?.persist(request).await {
            Response::Changed(_) => Ok(()),
            other => Err(failure(other)),
        }
    }
}

pub fn failure(response: Response) -> ErrorCode {
    match response {
        Response::Failed(error) => error,
        _ => ErrorCode::INTERNAL_ERROR,
    }
}
