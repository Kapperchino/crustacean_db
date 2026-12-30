use std::{
    collections::BTreeMap,
    ffi::{CString, c_int, c_void},
    mem, ptr,
    sync::{Arc, Mutex, OnceLock, Weak},
};

use crustacean_core::error::ErrorCode;
use crustacean_encryption::json::{Json, Spelling};
use crustacean_native_client::{
    multi_version::{Initialization, Origin, Protocol, Verdict},
    switching::{Change, Opening, Situation},
};
use crustacean_runtime::{
    event::{Event, Severity},
    fault::Fault,
    shared::Shared,
};
use crustacean_wire::greeting::ProtocolVersion;

use crate::{
    clients::{Attitude, Client, attitude, everyone, kept},
    convert::lock,
    database::{FdbDatabase, Location},
    errors::{INCOMPATIBLE_CLIENT, checked},
    exports::Api,
    future::{FdbFuture, Value, launch},
    network::{api_version, seat, tell},
    seats::Remote,
    versions::{
        Chosen, Station,
        calls::asked,
        quest::{Held, Service},
        relay::{Ending, Inner, Relay},
        sharing::{forget, shared},
        signal::{Listener, Seat, Signal},
    },
};

const FIRST_WITH_INLINE_CREATION: c_int = 610;
const FIRST_WITH_STABLE_INTERFACES: Protocol = Protocol(0x0fdb_00b0_7001_0000);
const FIRST_WITH_SHARED_STATE: c_int = 710;
const USE_CONFIGURATION: c_int = 800;
const DEFAULTS: [(c_int, c_int); 11] = [
    (405, 405),
    (500, 500),
    (501, 501),
    (502, 502),
    (503, 503),
    (504, 20),
    (505, 23),
    (506, 505),
    (700, 1100),
    (701, 701),
    (702, 712),
];

pub struct Connection {
    client: Arc<Client>,
    database: *mut FdbDatabase,
}

unsafe impl Send for Connection {}
unsafe impl Sync for Connection {}

impl Drop for Connection {
    fn drop(&mut self) {
        if let Some(destroy) = self.client.api.fdb_database_destroy {
            unsafe { destroy(self.database) };
        }
    }
}

impl Connection {
    pub fn client(&self) -> &Arc<Client> {
        &self.client
    }

    pub fn database(&self) -> *mut FdbDatabase {
        self.database
    }

    fn open(client: &Arc<Client>, location: &Location) -> Result<Self, ErrorCode> {
        let (api, mut database) = (&client.api, ptr::null_mut());
        let text = |text: &str| CString::new(text).map_err(|_| ErrorCode::INVALID_OPTION_VALUE);
        let created = match location {
            Location::ConnectionString(contents) => {
                let contents = text(contents)?;
                let create = api.fdb_create_database_from_connection_string;
                let create = create.ok_or(ErrorCode::UNSUPPORTED_OPERATION)?;
                unsafe { create(contents.as_ptr(), &raw mut database) }
            }
            Location::File(path) => {
                let path = text(path.as_deref().unwrap_or_default())?;
                let create = api.fdb_create_database;
                let create = create.ok_or(ErrorCode::UNSUPPORTED_OPERATION)?;
                unsafe { create(path.as_ptr(), &raw mut database) }
            }
        };
        checked(created)?;
        Ok(Self {
            client: client.clone(),
            database,
        })
    }

    async fn open_slowly(client: &Arc<Client>, location: &Location) -> Result<Self, Fault> {
        let path = match location {
            Location::ConnectionString(_) => Err(ErrorCode::UNSUPPORTED_OPERATION),
            Location::File(path) => Ok(path.clone().unwrap_or_default()),
        };
        let path =
            path.and_then(|path| CString::new(path).map_err(|_| ErrorCode::INVALID_OPTION_VALUE));
        let path = path.map_err(Fault::genuine)?;
        let cluster = asked(
            client,
            |api| {
                api.fdb_create_cluster
                    .map(|create| unsafe { create(path.as_ptr()) })
            },
            |api, future, out: *mut Address| {
                let get = api.fdb_future_get_cluster?;
                Some(unsafe { get(future, out.cast()) })
            },
        );
        let Address(cluster) = cluster.await?;
        let database = asked(
            client,
            |api| {
                let create = api.fdb_cluster_create_database?;
                let cluster = ptr::with_exposed_provenance_mut(cluster);
                Some(unsafe { create(cluster, b"DB".as_ptr(), 2) })
            },
            |api, future, out: *mut Address| {
                let get = api.fdb_future_get_database?;
                Some(unsafe { get(future, out.cast()) })
            },
        );
        let database = database.await;
        if let Some(destroy) = client.api.fdb_cluster_destroy {
            unsafe { destroy(ptr::with_exposed_provenance_mut(cluster)) };
        }
        let Address(database) = database?;
        Ok(Self {
            client: client.clone(),
            database: ptr::with_exposed_provenance_mut(database),
        })
    }

    fn choose(&self, chosen: &Chosen) -> Result<(), ErrorCode> {
        let set = self.client.api.fdb_database_set_option;
        let set = set.ok_or(ErrorCode::UNSUPPORTED_OPERATION)?;
        let (value, length) = chosen.parts();
        checked(unsafe { set(self.database, chosen.code, value, length) })
    }

    fn begin(&self) -> Option<Held> {
        let create = self.client.api.fdb_database_create_transaction?;
        let mut transaction = ptr::null_mut();
        checked(unsafe { create(self.database, &raw mut transaction) }).ok()?;
        Some(Held::new(&self.client, transaction))
    }

    fn busyness(&self) -> f64 {
        let ask = self.client.api.fdb_database_get_main_thread_busyness;
        ask.map_or(0.0, |ask| unsafe { ask(self.database) })
    }

    async fn protocol(&self, known: Option<Protocol>) -> Result<Protocol, Fault> {
        let known = known.map_or(0, |known| known.0);
        let found = asked(
            &self.client,
            |api| {
                let ask = api.fdb_database_get_server_protocol?;
                Some(unsafe { ask(self.database, known) })
            },
            |api, future, out: *mut u64| {
                let get = api.fdb_future_get_uint64?;
                Some(unsafe { get(future, out) })
            },
        );
        found
            .await
            .map(|found| Protocol(ProtocolVersion(found).version()))
    }

    async fn status(&self) -> Result<Json, Fault> {
        let inner = Inner::of(&self.client, |api| {
            let ask = api.fdb_database_get_client_status?;
            Some(unsafe { ask(self.database) })
        });
        let inner = crate::versions::calls::called(inner.map_err(Fault::genuine)?).await?;
        let (mut key, mut length) = (ptr::null(), 0);
        let read = inner.look(|api, future| {
            let get = api.fdb_future_get_key?;
            Some(unsafe { get(future, &raw mut key, &raw mut length) })
        });
        checked(read).map_err(Fault::genuine)?;
        let text = unsafe { crate::convert::bytes(key, length) };
        Json::read(&text, Spelling::Bytes).map_err(|_| Fault::INTERNAL)
    }
}

#[derive(Default)]
pub struct Address(pub usize);

struct Current {
    connection: Option<Arc<Connection>>,
    changed: Arc<Signal>,
}

struct Standing {
    initialization: Initialization,
    failure: Option<ErrorCode>,
    known: Option<Protocol>,
    lookout: Option<Arc<Connection>>,
}

#[derive(Default)]
struct Choices {
    database: Vec<Chosen>,
    transactions: Vec<Chosen>,
}

pub struct Hub {
    location: Location,
    own: Arc<Client>,
    clients: BTreeMap<u64, Arc<Client>>,
    current: Mutex<Current>,
    standing: Mutex<Standing>,
    choices: Mutex<Choices>,
    watch: OnceLock<Remote<Shared<()>>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Watch {
    Continued,
    Finished,
}

async fn look_out(hub: Weak<Hub>) -> Result<(), Fault> {
    let mut watch = Watch::Continued;
    while watch == Watch::Continued {
        let post = hub.upgrade().and_then(|hub| hub.lookout());
        watch = match post {
            None => Watch::Finished,
            Some((lookout, known)) => {
                let heard = lookout.protocol(known).await;
                drop(lookout);
                match hub.upgrade() {
                    Some(hub) => hub.hear(heard).await,
                    None => Watch::Finished,
                }
            }
        };
    }
    Ok(())
}

fn accepts(connection: &Connection, choices: &[Chosen]) -> bool {
    let refused = choices
        .iter()
        .find_map(|chosen| Some((chosen.code, connection.choose(chosen).err()?)));
    refused
        .into_iter()
        .map(|(code, error)| {
            let kind = c"ClusterVersionChangeOptionError";
            let refused = Event::new(Severity::Error, kind).unnamed();
            let refused = refused.detail(c"Option", i64::from(code));
            tell(refused.detail(c"ErrorCode", i64::from(error.0)));
        })
        .count()
        == 0
}

impl Hub {
    pub fn open(
        location: Location,
        own: Arc<Client>,
        clients: Vec<Arc<Client>>,
    ) -> Result<Arc<Self>, ErrorCode> {
        let lookout = Connection::open(&own, &location)?;
        everyone().for_each(|client| client.meet(|| Connection::open(client, &location)));
        let hub = Arc::new(Self {
            location,
            own,
            clients: kept(clients),
            current: Mutex::new(Current {
                connection: None,
                changed: Arc::default(),
            }),
            standing: Mutex::new(Standing {
                initialization: Initialization::Initializing,
                failure: None,
                known: None,
                lookout: Some(Arc::new(lookout)),
            }),
            choices: Mutex::default(),
            watch: OnceLock::new(),
        });
        let watched = Arc::downgrade(&hub);
        let watch = Remote::seat(move || Shared::launch(look_out(watched)));
        hub.watch.set(watch).unwrap_or_default();
        Ok(hub)
    }

    fn lookout(&self) -> Option<(Arc<Connection>, Option<Protocol>)> {
        let standing = lock(&self.standing);
        let lookout = standing.lookout.clone()?;
        Some((lookout, standing.known))
    }

    async fn hear(&self, heard: Result<Protocol, Fault>) -> Watch {
        match heard {
            Err(fault) => {
                self.lament(fault.code);
                Watch::Finished
            }
            Ok(next) => {
                self.follow_to(next).await;
                Watch::Continued
            }
        }
    }

    fn lament(&self, error: ErrorCode) {
        let failed = Event::info(c"ErrorGettingClusterProtocolVersion").unnamed();
        tell(failed.detail(c"ErrorCode", i64::from(error.0)));
        let verdict = {
            let mut standing = lock(&self.standing);
            let verdict = Verdict::on_failed_query(standing.initialization, error);
            if verdict == Verdict::Fatal {
                standing.initialization = Initialization::Failed;
                standing.failure = Some(error);
            }
            verdict
        };
        if verdict == Verdict::Fatal {
            let former = self.swap(None);
            former.tell(ErrorCode::CLUSTER_VERSION_CHANGED);
        }
    }

    async fn follow_to(&self, next: Protocol) {
        let client = self.clients.get(&next.family()).cloned();
        let (change, former) = {
            let mut standing = lock(&self.standing);
            let former = standing.known;
            let situation = Situation {
                initialization: standing.initialization,
                known: standing.known,
                next,
                client: client.as_ref().map(|client| client.origin),
                libraries_open: match api_version() {
                    FIRST_WITH_INLINE_CREATION.. => Opening::AtOnce,
                    _ => Opening::WhenReady,
                },
            };
            let change = situation.change();
            if change != Change::Ignore {
                standing.known = Some(next);
            }
            (change, former)
        };
        if !matches!(change, Change::Ignore | Change::Refresh) {
            let changed = Event::info(c"ProtocolVersionChanged").unnamed();
            tell(changed.detail(c"NewProtocolVersion", format!("{:x}", next.0)));
            former
                .iter()
                .for_each(|former| forget(&self.location.to_string(), *former));
        }
        match (change, client) {
            (Change::Connect, Some(client)) => {
                self.connect(next, Connection::open(&client, &self.location))
                    .await;
            }
            (Change::ConnectWhenReady, Some(client)) => {
                let opened = Connection::open_slowly(&client, &self.location).await;
                self.connect(next, opened.map_err(|fault| fault.code)).await;
            }
            (Change::Ignore | Change::Refresh, _) => {}
            _ => {
                lock(&self.standing).initialization = Initialization::Incompatible;
                self.connect(next, Err(INCOMPATIBLE_CLIENT)).await;
            }
        }
    }

    fn shares_state(&self, connection: &Connection) -> bool {
        let choices = &lock(&self.choices).database;
        let is_ordinary = choices
            .iter()
            .all(|chosen| chosen.code != USE_CONFIGURATION);
        let is_loaded = connection.client.origin == Origin::Loaded;
        is_loaded && is_ordinary && api_version() >= FIRST_WITH_SHARED_STATE
    }

    async fn share(&self, protocol: Protocol, connection: &Arc<Connection>) {
        let network = seat().filter(|_| self.shares_state(connection));
        if let Some(network) = network {
            let cluster = self.location.to_string();
            shared(network.station(), cluster, protocol, connection).await;
        }
    }

    async fn connect(&self, protocol: Protocol, opened: Result<Connection, ErrorCode>) {
        let choices = lock(&self.choices).database.clone();
        let connection = opened.ok();
        let connection = connection.filter(|connection| accepts(connection, &choices));
        let connection = connection.map(Arc::new);
        let watches_itself = protocol >= FIRST_WITH_STABLE_INTERFACES;
        let lookout = match connection.clone().filter(|_| watches_itself) {
            Some(connection) => Some(connection),
            None => Connection::open(&self.own, &self.location)
                .ok()
                .map(Arc::new),
        };
        let earlier = {
            let mut standing = lock(&self.standing);
            if connection.is_some() {
                standing.initialization = Initialization::Created;
            }
            let next = lookout.or_else(|| standing.lookout.clone());
            mem::replace(&mut standing.lookout, next)
        };
        if let Some(connection) = &connection {
            self.share(protocol, connection).await;
        }
        self.install(connection, choices.len());
        drop(earlier);
    }

    fn install(&self, connection: Option<Arc<Connection>>, applied: usize) {
        let former = {
            let choices = lock(&self.choices);
            let connection =
                connection.filter(|connection| accepts(connection, &choices.database[applied..]));
            self.swap(connection)
        };
        former.tell(ErrorCode::CLUSTER_VERSION_CHANGED);
    }

    fn swap(&self, connection: Option<Arc<Connection>>) -> Arc<Signal> {
        let next = Current {
            connection,
            changed: Arc::default(),
        };
        let earlier = mem::replace(&mut *lock(&self.current), next);
        earlier.changed
    }

    pub fn follow(
        &self,
        listener: Weak<impl Listener + 'static>,
    ) -> (Option<Arc<Connection>>, Option<Seat>) {
        let current = lock(&self.current);
        let seat = current.changed.join(listener).ok();
        (current.connection.clone(), seat)
    }

    fn current(&self) -> (Option<Arc<Connection>>, Arc<Signal>) {
        let current = lock(&self.current);
        (current.connection.clone(), current.changed.clone())
    }

    pub fn begin(&self) -> Service {
        let (connection, changed) = self.current();
        let held = connection.and_then(|connection| connection.begin());
        Service {
            held: held.map(Arc::new),
            changed,
        }
    }

    pub fn failure(&self) -> Option<ErrorCode> {
        let standing = lock(&self.standing);
        match (standing.initialization, attitude()) {
            (Initialization::Failed, _) => standing.failure,
            (Initialization::Incompatible, Attitude::Failing) => Some(INCOMPATIBLE_CLIENT),
            _ => None,
        }
    }

    pub fn transaction_defaults(&self) -> Vec<Chosen> {
        lock(&self.choices).transactions.clone()
    }

    pub fn choose(&self, chosen: Chosen) -> Result<(), ErrorCode> {
        let default = DEFAULTS.iter().find(|(code, _)| *code == chosen.code);
        let mut choices = lock(&self.choices);
        if let Some((_, code)) = default {
            choices.transactions.retain(|known| known.code != *code);
            let chosen = Chosen::new(*code, chosen.value.clone());
            choices.transactions.push(chosen);
        }
        choices.database.push(chosen.clone());
        let (connection, _) = self.current();
        connection.map_or(Ok(()), |connection| connection.choose(&chosen))
    }

    pub fn adopt_state(&self, state: *mut c_void) {
        let (connection, _) = self.current();
        if let Some(connection) = connection
            && let Some(set) = connection.client.api.fdb_database_set_shared_state
        {
            unsafe { set(connection.database, state) };
        }
    }

    pub fn busyness(&self) -> f64 {
        let (connection, _) = self.current();
        connection.map_or(0.0, |connection| connection.busyness())
    }

    pub fn protocol(&self, expected: u64) -> *mut FdbFuture {
        let lookout = lock(&self.standing).lookout.clone();
        let inner = lookout.ok_or(ErrorCode::OPERATION_CANCELLED);
        let inner = inner.and_then(|lookout| {
            Inner::of(lookout.client(), |api| {
                let ask = api.fdb_database_get_server_protocol?;
                Some(unsafe { ask(lookout.database(), expected) })
            })
        });
        match inner {
            Ok(inner) => Relay::start(Some(inner), &[], Ending::Plain),
            Err(error) => Relay::settled(Err(error)),
        }
    }

    pub fn is_connected(&self) -> bool {
        self.current().0.is_some()
    }

    pub fn status(self: &Arc<Self>) -> *mut FdbFuture {
        let hub = self.clone();
        let seat = Remote::seat(|| ());
        let report = launch(&seat, move |()| {
            Box::pin(async move { Ok(Value::Key(hub.report().await.to_bytes().into())) })
        });
        Relay::start(Some(Inner::new(&self.own, report)), &[], Ending::Plain)
    }

    async fn report(&self) -> Json {
        let (connection, _) = self.current();
        let source = connection.or_else(|| lock(&self.standing).lookout.clone());
        let status = match source {
            Some(connection) => connection.status().await,
            None => Err(Fault::genuine(ErrorCode::OPERATION_CANCELLED)),
        };
        self.described(status)
    }

    fn described(&self, status: Result<Json, Fault>) -> Json {
        let standing = lock(&self.standing);
        let is_failed = standing.initialization == Initialization::Failed;
        let is_healthy = status
            .as_ref()
            .is_ok_and(|status| status.member("Healthy") == Some(&Json::Boolean(true)));
        let is_created = standing.initialization == Initialization::Created;
        let number = |error: ErrorCode| Json::Integer(error.0.into());
        let (status, trouble) = match (is_failed, status) {
            (true, _) => (None, None),
            (false, Ok(status)) => (Some(status), None),
            (false, Err(fault)) => (None, Some(number(fault.code))),
        };
        let failure = standing.failure.filter(|_| is_failed);
        Json::object([
            (
                "AvailableClients",
                Json::Array(
                    self.clients
                        .values()
                        .map(|client| client.described())
                        .collect(),
                ),
            ),
            ("ConnectionRecord", text(&self.location.to_string())),
            (
                "Healthy",
                Json::Boolean(!is_failed && is_created && is_healthy),
            ),
            ("InitializationState", text(state(standing.initialization))),
        ])
        .with("DatabaseStatus", status)
        .with("ErrorRetrievingDatabaseStatus", trouble)
        .with("InitializationError", failure.map(number))
        .with(
            "ProtocolVersion",
            standing.known.map(|known| text(&format!("{:x}", known.0))),
        )
    }
}

fn text(text: &str) -> Json {
    Json::Text(text.as_bytes().to_vec())
}

fn state(initialization: Initialization) -> &'static str {
    match initialization {
        Initialization::Initializing => "initializing",
        Initialization::Failed => "initialization_failed",
        Initialization::Created => "created",
        Initialization::Incompatible => "incompatible",
        Initialization::Closed => "closed",
    }
}

impl Station for Hub {
    type Handle = FdbDatabase;

    fn ask(
        &self,
        call: impl FnOnce(&Api, *mut FdbDatabase) -> Option<*mut FdbFuture>,
    ) -> *mut FdbFuture {
        let (connection, changed) = self.current();
        match (connection, self.failure()) {
            (Some(connection), _) => {
                match Inner::of(&connection.client, |api| call(api, connection.database)) {
                    Ok(inner) => Relay::start(Some(inner), &[&changed], Ending::Plain),
                    Err(error) => Relay::settled(Err(error)),
                }
            }
            (None, Some(error)) => Relay::settled(Err(error)),
            (None, None) => Relay::start(None, &[&changed], Ending::Plain),
        }
    }
}
