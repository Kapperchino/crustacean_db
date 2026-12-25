use std::{
    future::Future,
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use crustacean_core::{
    error::ErrorCode,
    key::KeyRange,
    mapper::Mapper,
    protocol::{Query, Response, Row},
    selector::KeySelector,
    store::Snapshot,
    system::GENERATION,
    version::{Version, Versionstamp},
};
use tokio::{
    sync::{OnceCell, RwLock, watch},
    time::{Instant, sleep_until},
};
use tokio_util::task::AbortOnDropHandle;

use crate::{
    commit::{PendingCommit, Settlement},
    cost::Meter,
    database::{Database, failure, lock},
    dialect::{AddressFormat, CancelledReadVersion, ReadPointAfterCommit, SpecialKeySupport},
    fate::Fate,
    mapped::MappedPage,
    options::{Options, OwnWrites, Setting},
    page::PageRequest,
    reading::Reading,
    scan::{Page, View},
    special::{self, Conflicts, Module},
    tenant::{self, Prefix, Space},
    work::{Baseline, Signal, Work},
    write::{Write, longest_readable, longest_writable},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Isolation {
    Serializable,
    Snapshot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConflictKind {
    Read,
    Write,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Undecided,
    Settled(Settlement),
    Failed,
}

#[derive(Default)]
struct ReadPoint {
    version: OnceCell<Version>,
    meter: Arc<Meter>,
}

pub struct History {
    pub committed: Version,
    pub conflicting: Vec<KeyRange>,
}

impl Default for History {
    fn default() -> Self {
        Self {
            committed: Version(-1),
            conflicting: Vec::new(),
        }
    }
}

pub type Ledger = Arc<Mutex<History>>;

pub struct Attempt {
    database: Database,
    space: Space,
    ledger: Ledger,
    started: Instant,
    fate: Fate,
    outcome: watch::Sender<Outcome>,
    read_point: Mutex<Arc<ReadPoint>>,
    prefix: OnceCell<Prefix>,
    outstanding: Arc<RwLock<()>>,
    work: Mutex<Work>,
    timer: Mutex<Option<AbortOnDropHandle<()>>>,
}

impl Drop for Attempt {
    fn drop(&mut self) {
        self.abandon(ErrorCode::TRANSACTION_CANCELLED);
    }
}

impl Attempt {
    pub fn start(
        database: Database,
        space: Space,
        ledger: Ledger,
        started: Instant,
        baseline: Baseline,
        carried: Vec<Setting>,
    ) -> Arc<Self> {
        let attempt = Arc::new(Self {
            database,
            space,
            ledger,
            started,
            fate: Fate::default(),
            outcome: watch::Sender::new(Outcome::Undecided),
            read_point: Mutex::default(),
            prefix: OnceCell::new(),
            outstanding: Arc::default(),
            work: Mutex::new(Work::new(baseline, carried)),
            timer: Mutex::new(None),
        });
        attempt.arm_timer();
        attempt
    }

    pub fn database(&self) -> &Database {
        &self.database
    }

    pub fn space(&self) -> &Space {
        &self.space
    }

    pub fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    pub fn fate(&self) -> &Fate {
        &self.fate
    }

    pub fn work(&self) -> &Mutex<Work> {
        &self.work
    }

    pub fn options(&self) -> Options {
        *lock(&self.work).options()
    }

    pub fn carried(&self) -> Vec<Setting> {
        lock(&self.work).carried().to_vec()
    }

    pub fn configure(self: &Arc<Self>, setting: Result<Setting, ErrorCode>) {
        let applied = {
            let mut work = lock(&self.work);
            let applied =
                setting.and_then(|setting| work.configure(&setting, &self.space).map(|_| setting));
            work.defer(applied.as_ref().map(|_| ()).map_err(|error| *error));
            applied
        };
        if let Ok(Setting::Timeout(_)) = applied {
            self.arm_timer();
        }
    }

    pub fn abandon(&self, reason: ErrorCode) {
        self.fate.seal(reason);
        lock(&self.work).release_watches(&Signal::Failed(reason));
    }

    fn read_point(&self) -> Arc<ReadPoint> {
        lock(&self.read_point).clone()
    }

    pub fn cached_read_version(&self) -> Option<Version> {
        self.read_point().version.get().copied()
    }

    pub fn meter(&self) -> Arc<Meter> {
        self.read_point().meter.clone()
    }

    pub fn total_cost(&self) -> Result<u64, ErrorCode> {
        lock(&self.work).valid()?;
        Ok(self.meter().total())
    }

    pub fn approximate_size(&self) -> Result<usize, ErrorCode> {
        let work = lock(&self.work);
        work.valid()?;
        Ok(work.size())
    }

    pub fn tag_throttled_seconds(&self) -> Result<f64, ErrorCode> {
        lock(&self.work).valid().map(|_| 0.0)
    }

    pub fn set_read_version(&self, version: Version) {
        let mut work = lock(&self.work);
        let outcome = work.valid().and_then(|_| match version.0 {
            1.. => self
                .read_point()
                .version
                .set(version)
                .map_err(|_| ErrorCode::READ_VERSION_ALREADY_SET),
            _ => Err(ErrorCode::VERSION_INVALID),
        });
        work.defer(outcome);
    }

    pub fn read_version(
        self: &Arc<Self>,
    ) -> impl Future<Output = Result<Version, ErrorCode>> + Send + use<> {
        let attempt = self.clone();
        let valid = lock(&self.work).valid();
        async move {
            valid?;
            match attempt.database.dialect().cancelled_read_version {
                CancelledReadVersion::Served => attempt.obtain_read_version().await,
                CancelledReadVersion::Refused => {
                    attempt.fate.guard(attempt.obtain_read_version()).await
                }
            }
        }
    }

    pub async fn obtain_read_version(&self) -> Result<Version, ErrorCode> {
        self.read_point()
            .version
            .get_or_try_init(|| self.database.read_version())
            .await
            .copied()
    }

    pub async fn obtain_prefix(&self) -> Result<Prefix, ErrorCode> {
        match &self.space {
            Space::Database => Ok(Prefix::default()),
            Space::Tenant(tenant) => self
                .prefix
                .get_or_try_init(|| async {
                    let version = self.obtain_read_version().await?;
                    tenant
                        .confirmed_id(&self.database, version)
                        .await
                        .map(Prefix::from)
                })
                .await
                .cloned(),
        }
    }

    async fn latest_prefix(&self) -> Result<Prefix, ErrorCode> {
        match &self.space {
            Space::Database => Ok(Prefix::default()),
            Space::Tenant(tenant) => {
                self.obtain_read_version().await?;
                let version = self.database.read_version().await?;
                tenant
                    .confirmed_id(&self.database, version)
                    .await
                    .map(Prefix::from)
            }
        }
    }

    pub fn write(&self, write: Result<Write, ErrorCode>) {
        let floor = self.cached_read_version().unwrap_or_default();
        let dialect = self.database.dialect();
        let mut work = lock(&self.work);
        let outcome =
            write.and_then(|write| work.write(write, floor, &self.space, dialect, &self.fate));
        work.defer(outcome);
    }

    pub fn add_conflict(&self, kind: ConflictKind, range: &KeyRange) {
        let mut work = lock(&self.work);
        let outcome = work.add_conflict(kind, range, self.database.dialect(), &self.fate);
        work.defer(outcome);
    }

    fn begin_read(
        self: &Arc<Self>,
        isolation: Isolation,
        legal: impl FnOnce(&Options) -> Result<(), ErrorCode>,
    ) -> Result<Reading, ErrorCode> {
        let mut work = lock(&self.work);
        work.admit(&self.fate)?;
        legal(work.options())?;
        let guard = self
            .outstanding
            .clone()
            .try_read_owned()
            .map_err(|_| ErrorCode::USED_DURING_COMMIT)?;
        Ok(Reading::new(
            self.clone(),
            work.read(isolation),
            Bytes::from_static(work.options().read_ceiling()),
            isolation,
            guard,
        ))
    }

    async fn track<T>(
        &self,
        read: impl Future<Output = Result<T, ErrorCode>>,
    ) -> Result<T, ErrorCode> {
        self.fate
            .guard(async {
                read.await
                    .inspect_err(|error| lock(&self.work).doom(*error))
            })
            .await
    }

    pub fn get(
        self: &Arc<Self>,
        key: Bytes,
        isolation: Isolation,
    ) -> impl Future<Output = Result<Option<Bytes>, ErrorCode>> + Send + use<> {
        let attempt = self.clone();
        let route = match self.serves_specially(&key) {
            true => Route::Special(lock(&self.work).valid()),
            false => Route::Plain(self.begin_read(isolation, |options| options.may_read(&key))),
        };
        async move {
            match route {
                Route::Special(valid) => {
                    valid?;
                    attempt.get_special(&key).await
                }
                Route::Plain(reading) => {
                    let reading = reading?;
                    match key.len() <= longest_readable(&key) {
                        true => attempt.track(reading.get(&key)).await,
                        false => Ok(None),
                    }
                }
            }
        }
    }

    pub fn get_key(
        self: &Arc<Self>,
        selector: KeySelector,
        isolation: Isolation,
    ) -> impl Future<Output = Result<Bytes, ErrorCode>> + Send + use<> {
        let attempt = self.clone();
        let reading = self.begin_read(isolation, |options| options.may_read_up_to(&selector.key));
        async move {
            let reading = reading?;
            attempt.track(reading.get_key(&selector)).await
        }
    }

    pub fn get_range(
        self: &Arc<Self>,
        request: PageRequest,
    ) -> impl Future<Output = Result<Page, ErrorCode>> + Send + use<> {
        let attempt = self.clone();
        let route = match self.serves_range_specially(&request) {
            true => Route::Special(lock(&self.work).valid()),
            false => Route::Plain(self.begin_read(request.isolation, |options| {
                options.may_read_up_to(request.highest())
            })),
        };
        async move {
            match route {
                Route::Special(valid) => {
                    valid?;
                    attempt.get_special_range(request).await
                }
                Route::Plain(reading) => {
                    let reading = reading?;
                    match request.normalized() {
                        Some(request) => attempt.track(reading.get_range(&request)).await,
                        None => Ok(Page::default()),
                    }
                }
            }
        }
    }

    pub fn get_mapped_range(
        self: &Arc<Self>,
        request: PageRequest,
        mapper: Bytes,
    ) -> impl Future<Output = Result<MappedPage, ErrorCode>> + Send + use<> {
        let attempt = self.clone();
        let reading = match self.serves_range_specially(&request) {
            true => Err(ErrorCode::CLIENT_INVALID_OPERATION),
            false => self.begin_read(request.isolation, |options| {
                options.may_read_up_to(request.highest())
            }),
        };
        let supported = match (request.isolation, self.options().reads) {
            (Isolation::Serializable, OwnWrites::Visible) => Ok(()),
            _ => Err(ErrorCode::UNSUPPORTED_OPERATION),
        };
        async move {
            let reading = reading?;
            match request.normalized() {
                None => Ok(MappedPage::default()),
                Some(request) => {
                    supported?;
                    let mapper = Mapper::try_from(&mapper)?;
                    attempt
                        .fate
                        .guard(reading.get_mapped_range(&request, &mapper))
                        .await
                }
            }
        }
    }

    async fn locate(&self, key: &Bytes) -> Result<Response, ErrorCode> {
        let key = self.obtain_prefix().await?.key(key);
        let version = self.obtain_read_version().await?;
        self.database.read(version, Query::Get(key)).await
    }

    pub fn addresses(
        self: &Arc<Self>,
        key: Bytes,
    ) -> impl Future<Output = Result<Vec<String>, ErrorCode>> + Send + use<> {
        let attempt = self.clone();
        let reading = self.begin_read(Isolation::Snapshot, |_| Ok(()));
        async move {
            let _reading = reading?;
            attempt.track(attempt.locate(&key)).await?;
            let connection = attempt.database.cluster()?.connection_string();
            let coordinator = connection.coordinator();
            let host = coordinator
                .rsplit_once(':')
                .map_or(coordinator, |(host, _)| host);
            Ok(vec![match attempt.options().address_format {
                AddressFormat::Host => host.to_owned(),
                AddressFormat::HostAndPort => coordinator.to_owned(),
            }])
        }
    }

    pub fn estimated_size(
        self: &Arc<Self>,
        range: KeyRange,
    ) -> impl Future<Output = Result<usize, ErrorCode>> + Send + use<> {
        let attempt = self.clone();
        let admitted = lock(&self.work).admit(&self.fate);
        async move {
            admitted?;
            let range = attempt
                .fate
                .guard(attempt.latest_prefix())
                .await?
                .range(&range);
            match attempt.query(Query::Size(range)).await? {
                Response::Size(size) => Ok(size),
                other => Err(failure(other)),
            }
        }
    }

    pub fn split_points(
        self: &Arc<Self>,
        range: KeyRange,
        chunk: usize,
    ) -> impl Future<Output = Result<Vec<Bytes>, ErrorCode>> + Send + use<> {
        let attempt = self.clone();
        let admitted = {
            let work = lock(&self.work);
            work.admit(&self.fate)
                .and_then(|_| work.options().may_read_up_to(range.end()))
        };
        async move {
            admitted?;
            let prefix = attempt.fate.guard(attempt.latest_prefix()).await?;
            let query = Query::SplitPoints {
                range: prefix.range(&range),
                chunk,
            };
            match attempt.query(query).await? {
                Response::Keys(keys) => Ok(keys.iter().map(|key| prefix.strip(key)).collect()),
                other => Err(failure(other)),
            }
        }
    }

    async fn query(&self, query: Query) -> Result<Response, ErrorCode> {
        self.fate.guard(self.database.read_latest(query)).await
    }

    pub fn watch(
        self: &Arc<Self>,
        key: Bytes,
    ) -> impl Future<Output = Result<(), ErrorCode>> + Send + use<> {
        let database = self.database.clone();
        let unbounded = database.dialect().conflict_bounds;
        let reading = self.begin_read(Isolation::Serializable, |options| {
            match options.reads {
                OwnWrites::Hidden => Err(ErrorCode::WATCHES_DISABLED),
                OwnWrites::Visible => Ok(()),
            }?;
            options.may_watch(&key, unbounded)?;
            (key.len() <= longest_writable(&key, options.addressing))
                .then_some(())
                .ok_or(ErrorCode::KEY_TOO_LARGE)
        });
        let registration = reading.map(|reading| {
            let changes = lock(&self.work).watch(key.clone());
            (reading, changes)
        });
        async move {
            let (reading, mut changes) = registration?;
            let known = reading.finish_watch_read(&key).await?;
            let slot = database.reserve_watch()?;
            let signal = changes
                .wait_for(|signal| match signal {
                    Signal::Quiet => false,
                    Signal::Overwritten(value) => *value != known.value,
                    Signal::Touched | Signal::Armed(_) | Signal::Failed(_) => true,
                })
                .await
                .map(|signal| signal.clone())
                .map_err(|_| ErrorCode::TRANSACTION_CANCELLED)?;
            match signal {
                Signal::Armed(version) => {
                    database
                        .wait_for_change(known.location, known.value, version)
                        .await?;
                }
                Signal::Failed(error) => Err(error)?,
                Signal::Quiet | Signal::Overwritten(_) | Signal::Touched => (),
            }
            drop(slot);
            Ok(())
        }
    }

    pub fn versionstamp(
        self: &Arc<Self>,
    ) -> impl Future<Output = Result<Versionstamp, ErrorCode>> + Send + use<> {
        let mut outcome = self.outcome.subscribe();
        let reserved = lock(&self.work).reserve(&self.fate);
        let sealed = self.fate.watch();
        async move {
            reserved?;
            let decided = async {
                let decided = outcome
                    .wait_for(|outcome| *outcome != Outcome::Undecided)
                    .await
                    .map(|outcome| *outcome);
                match decided {
                    Ok(Outcome::Settled(Settlement::At(stamp))) => Ok(stamp),
                    Ok(Outcome::Settled(Settlement::ReadOnly)) => Err(ErrorCode::NO_COMMIT_VERSION),
                    Ok(Outcome::Failed | Outcome::Undecided) => {
                        Err(ErrorCode::TRANSACTION_INVALID_VERSION)
                    }
                    Err(_) => Err(ErrorCode::TRANSACTION_CANCELLED),
                }
            };
            tokio::select! {
                biased;
                stamp = decided => stamp,
                reason = sealed => Err(reason),
            }
        }
    }

    pub fn begin_commit(self: &Arc<Self>) -> Result<PendingCommit, ErrorCode> {
        lock(&self.work)
            .begin_commit(&self.fate)
            .map(|_| PendingCommit::new(self.clone()))
    }

    pub async fn quiesce(&self) {
        drop(self.outstanding.write().await);
    }

    pub fn conclude(&self, settled: Result<Settlement, ErrorCode>) {
        let signal = match settled {
            Err(error) => Signal::Failed(error),
            Ok(Settlement::At(stamp)) => Signal::Armed(stamp.version),
            Ok(Settlement::ReadOnly) => {
                Signal::Armed(self.cached_read_version().unwrap_or_default())
            }
        };
        lock(&self.work).release_watches(&signal);
        let _ = settled.map(|settlement| {
            lock(&self.ledger).committed = settlement.version();
            match self.database.dialect().read_point_after_commit {
                ReadPointAfterCommit::Renewed => *lock(&self.read_point) = Arc::default(),
                ReadPointAfterCommit::Kept => (),
            }
        });
        self.outcome
            .send_replace(settled.map_or(Outcome::Failed, Outcome::Settled));
    }

    fn serves_specially(&self, key: &Bytes) -> bool {
        match self.database.dialect().special_keys {
            SpecialKeySupport::Classic => [
                special::STATUS,
                special::CLUSTER_FILE_PATH,
                special::CONNECTION_STRING,
            ]
            .contains(&key.as_ref()),
            SpecialKeySupport::Readable | SpecialKeySupport::Writable => special::is_special(key),
        }
    }

    fn serves_range_specially(&self, request: &PageRequest) -> bool {
        match self.database.dialect().special_keys {
            SpecialKeySupport::Classic => request.begin.key == special::CLASSIC_WORKER_INTERFACES,
            SpecialKeySupport::Readable | SpecialKeySupport::Writable => {
                special::is_special_range(&request.begin.key, &request.end.key)
            }
        }
    }

    async fn get_special(self: &Arc<Self>, key: &Bytes) -> Result<Option<Bytes>, ErrorCode> {
        match (special::is_prefix(key), Module::containing(key)) {
            (true, _) => Ok(None),
            (false, None) => Err(ErrorCode::SPECIAL_KEYS_NO_MODULE_FOUND),
            (false, Some(module)) => {
                let module = module.accessible_from(&self.space)?;
                let window = KeyRange::single(key.clone());
                Ok(self.synthesize(module, &window).await?.get(key).cloned())
            }
        }
    }

    async fn get_special_range(self: &Arc<Self>, request: PageRequest) -> Result<Page, ErrorCode> {
        match (
            self.database.dialect().special_keys,
            request.clone().normalized(),
        ) {
            (_, None) => Ok(Page::default()),
            (SpecialKeySupport::Classic, Some(request)) => {
                let connection = self.database.cluster()?.connection_string();
                let address = connection.coordinator();
                let interface = special::row(address.as_bytes(), address.to_owned());
                Ok(PageRequest {
                    begin: KeySelector::first_at_or_after(Bytes::new()),
                    end: KeySelector::first_at_or_after(Bytes::from_static(b"\xff")),
                    ..request
                }
                .select(&special::collect([interface])))
            }
            (_, Some(request)) => {
                let scope = self.options().special_scope;
                let modules = Module::between(&request.begin.key, &request.end.key, scope)?;
                let mut rows = Vec::new();
                for module in modules {
                    let module = module.accessible_from(&self.space)?;
                    let window = request.window()?.unwrap_or(module.boundary());
                    rows.push(self.synthesize(module, &window).await?);
                }
                Ok(request.select(&special::collect(
                    rows.iter().flat_map(Snapshot::iter).map(Row::from),
                )))
            }
        }
    }

    async fn synthesize(
        self: &Arc<Self>,
        module: Module,
        window: &KeyRange,
    ) -> Result<Snapshot, ErrorCode> {
        let cluster = self.database.cluster()?;
        let connection = cluster.connection_string();
        match module {
            Module::Status => {
                let generation = Query::Get(Bytes::from_static(GENERATION));
                match self.query(generation).await? {
                    Response::Value(generation) => Ok(special::collect([special::status(
                        generation.as_ref(),
                        connection.coordinator(),
                    )])),
                    other => Err(failure(other)),
                }
            }
            Module::ClusterFilePath => Ok(special::collect([special::row(
                special::CLUSTER_FILE_PATH,
                cluster.location().to_owned(),
            )])),
            Module::ConnectionString => Ok(special::collect([special::row(
                special::CONNECTION_STRING,
                connection.as_str().to_owned(),
            )])),
            Module::WorkerInterfaces => Ok(special::collect([special::worker_interface(
                connection.coordinator(),
            )])),
            Module::Tracing => Ok(match self.database.dialect().special_keys {
                SpecialKeySupport::Writable => special::collect(lock(&self.work).trace().rows()),
                SpecialKeySupport::Classic | SpecialKeySupport::Readable => Snapshot::default(),
            }),
            Module::Transaction => {
                let conflicting = lock(&self.ledger).conflicting.clone();
                let work = lock(&self.work);
                Ok(special::collect(
                    Conflicts {
                        reads: work.reads().ranges(),
                        writes: work.writes().ranges(),
                        conflicting,
                    }
                    .rows(),
                ))
            }
            Module::Management => self.fate.race(self.tenant_records(window)).await,
            Module::ErrorMessage => Ok(Snapshot::default()),
            Module::ActorLineage
            | Module::ActorProfilerConf
            | Module::ClusterId
            | Module::Configuration
            | Module::GlobalConfig
            | Module::Metrics => Err(ErrorCode::UNSUPPORTED_OPERATION),
        }
    }

    async fn tenant_records(self: &Arc<Self>, window: &KeyRange) -> Result<Snapshot, ErrorCode> {
        match special::tenants_within(window) {
            None => Ok(Snapshot::default()),
            Some(window) => {
                let records = tenant::stored_records(&window)?;
                let view = View::system(self.clone());
                let scanned = view.scan_all(records.clone()).await?;
                lock(&self.work).depend_on_system(&records);
                let rows: Vec<_> = scanned
                    .into_iter()
                    .map(tenant::present)
                    .collect::<Result<_, _>>()?;
                Ok(special::collect(rows))
            }
        }
    }

    fn arm_timer(self: &Arc<Self>) {
        let deadline = self.options().timeout.map(|timeout| self.started + timeout);
        if deadline.is_some_and(|deadline| deadline <= Instant::now()) {
            self.fate.seal(ErrorCode::TRANSACTION_TIMED_OUT);
        }
        let attempt = Arc::downgrade(self);
        *lock(&self.timer) = deadline.map(|deadline| {
            AbortOnDropHandle::new(self.database.runtime().spawn(async move {
                sleep_until(deadline).await;
                attempt
                    .upgrade()
                    .inspect(|attempt| attempt.fate.seal(ErrorCode::TRANSACTION_TIMED_OUT));
            }))
        });
    }
}

enum Route {
    Special(Result<(), ErrorCode>),
    Plain(Result<Reading, ErrorCode>),
}
